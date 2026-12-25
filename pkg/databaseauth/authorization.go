// Package databaseauth signs explicit Databases contract actions on the client.
// The agent still signs the full SQL as a JWS. It never derives authority to
// charge an account or delete a database from an incoming SQL string.
package databaseauth

import (
	"context"
	"crypto/ecdsa"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"regexp"
	"time"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
)

// Reader is the read-only subset of ethclient.Client needed for signing.
type Reader interface {
	ChainID(context.Context) (*big.Int, error)
	CallContract(context.Context, ethereum.CallMsg, *big.Int) ([]byte, error)
}

type Action uint8

const (
	CreateDatabase Action = 1
	DeleteDatabase Action = 2
	CreateTable    Action = 3
	Grant          Action = 4
	Revoke         Action = 5
)

// The Databases contract signs the exact table type, including for requests
// made before the network supports explicit per-table selection.
const (
	TableTypeUser   = "user"
	TableTypeUserSI = "user_si"
)

// Request describes one locally approved operation. MaxFee is in token base
// units and must be explicit, including zero. Deadline is an absolute expiry.
type Request struct {
	ChainID    uint64
	Contract   common.Address
	Action     Action
	Database   string
	Table      string         // CreateTable only
	TableType  string         // CreateTable only. Empty signs TableTypeUser.
	Grantee    common.Address // Grant or Revoke only
	PublicRead bool           // explicitly target the zero-address wildcard for Read
	Bits       uint8          // Read=1, Write=2, Admin=4
	MaxFee     *big.Int
	Deadline   time.Time
}

var (
	identifier      = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
	processorSuffix = regexp.MustCompile(`_[0-9]+$`)
	stringArg       = argument("string")
	addressArg      = argument("address")
	uint8Arg        = argument("uint8")
	uint256Arg      = argument("uint256")
	bytes32Arg      = argument("bytes32")
	envelope        = abi.Arguments{addressArg, uint256Arg, uint256Arg, argument("bytes")}
)

func argument(name string) abi.Argument {
	typ, err := abi.NewType(name, "", nil)
	if err != nil {
		panic(err)
	} // constant types only
	return abi.Argument{Type: typ}
}

func hashABI(args abi.Arguments, values ...any) (common.Hash, error) {
	b, err := args.Pack(values...)
	if err != nil {
		return common.Hash{}, err
	}
	return crypto.Keccak256Hash(b), nil
}

func (r Request) paramsHash() (common.Hash, error) {
	if !identifier.MatchString(r.Database) || (r.Action == CreateDatabase && processorSuffix.MatchString(r.Database)) {
		return common.Hash{}, errors.New("invalid or reserved database ID")
	}
	if r.Action != CreateTable && (r.Table != "" || r.TableType != "") {
		return common.Hash{}, errors.New("unexpected table")
	}
	if r.Action != Grant && r.Action != Revoke && (r.Grantee != (common.Address{}) || r.Bits != 0 || r.PublicRead) {
		return common.Hash{}, errors.New("unexpected permission parameters")
	}
	switch r.Action {
	case CreateDatabase, DeleteDatabase:
		return common.Hash{}, nil
	case CreateTable:
		if !identifier.MatchString(r.Table) {
			return common.Hash{}, errors.New("invalid table ID")
		}
		kind := r.TableType
		if kind == "" {
			kind = TableTypeUser
		}
		if kind != TableTypeUser && kind != TableTypeUserSI {
			return common.Hash{}, errors.New("unsupported table type")
		}
		return hashABI(abi.Arguments{stringArg, stringArg}, r.Table, kind)
	case Grant, Revoke:
		if r.PublicRead != (r.Grantee == (common.Address{})) || (r.PublicRead && r.Bits != 1) || r.Bits == 0 || r.Bits&^7 != 0 {
			return common.Hash{}, errors.New("invalid grantee or permission bits")
		}
		return hashABI(abi.Arguments{addressArg, uint8Arg}, r.Grantee, r.Bits)
	default:
		return common.Hash{}, errors.New("unknown database action")
	}
}

func (r Request) nonce(ctx context.Context, rpc Reader) (*big.Int, error) {
	chain, err := rpc.ChainID(ctx)
	if err != nil {
		return nil, fmt.Errorf("read chain ID: %w", err)
	}
	if chain == nil || !chain.IsUint64() || chain.Uint64() != r.ChainID {
		return nil, errors.New("unexpected chain ID")
	}
	arg, err := (abi.Arguments{stringArg}).Pack(r.Database)
	if err != nil {
		return nil, err
	}
	data := append(crypto.Keccak256([]byte("databaseNonce(string)"))[:4], arg...)
	reply, err := rpc.CallContract(ctx, ethereum.CallMsg{To: &r.Contract, Data: data}, nil)
	if err != nil {
		return nil, fmt.Errorf("read database nonce: %w", err)
	}
	if len(reply) != 32 {
		return nil, errors.New("invalid database nonce response")
	}
	return new(big.Int).SetBytes(reply), nil
}

// SignPrefix returns the leading SQL comment to prepend verbatim to the
// matching query before sending it through the agent. Use a trusted chain
// reader, a context with a timeout, and the payer's key (even in operator
// mode). Serialize requests per database until the previous one confirms.
// The prefix is a bearer authorization until its nonce is spent or it expires.
func (r Request) SignPrefix(ctx context.Context, rpc Reader, key *ecdsa.PrivateKey) (string, error) {
	if r.ChainID == 0 || r.Contract == (common.Address{}) || key == nil || key.Curve != crypto.S256() || key.D == nil || key.X == nil || key.Y == nil || rpc == nil {
		return "", errors.New("missing chain ID, contract, key or chain reader")
	}
	if r.MaxFee == nil || r.MaxFee.Sign() < 0 || r.MaxFee.BitLen() > 256 || (r.Action != CreateDatabase && r.Action != CreateTable && r.MaxFee.Sign() != 0) {
		return "", errors.New("invalid fee cap")
	}
	r.MaxFee = new(big.Int).Set(r.MaxFee)
	params, err := r.paramsHash()
	if err != nil {
		return "", err
	}
	nonce, err := r.nonce(ctx, rpc)
	if err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	now := time.Now()
	if r.Deadline.Unix() <= now.Unix() || r.Deadline.After(now.Add(10*time.Minute)) {
		return "", errors.New("deadline must expire within ten minutes")
	}
	deadline := big.NewInt(r.Deadline.Unix())
	account := crypto.PubkeyToAddress(key.PublicKey)
	domain, err := hashABI(abi.Arguments{bytes32Arg, bytes32Arg, bytes32Arg, uint256Arg, addressArg},
		crypto.Keccak256Hash([]byte("EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)")),
		crypto.Keccak256Hash([]byte("Sentio Databases")), crypto.Keccak256Hash([]byte("1")), new(big.Int).SetUint64(r.ChainID), r.Contract)
	if err != nil {
		return "", err
	}
	body, err := hashABI(abi.Arguments{bytes32Arg, uint8Arg, bytes32Arg, addressArg, bytes32Arg, uint256Arg, uint256Arg, uint256Arg},
		crypto.Keccak256Hash([]byte("DatabaseAction(uint8 action,string databaseId,address account,bytes32 paramsHash,uint256 nonce,uint256 deadline,uint256 maxFee)")),
		uint8(r.Action), crypto.Keccak256Hash([]byte(r.Database)), account, params, nonce, deadline, r.MaxFee)
	if err != nil {
		return "", err
	}
	sig, err := crypto.Sign(crypto.Keccak256([]byte{0x19, 0x01}, domain[:], body[:]), key)
	if err != nil {
		return "", err
	}
	sig[64] += 27
	encoded, err := envelope.Pack(account, deadline, r.MaxFee, sig)
	if err != nil {
		return "", err
	}
	prefix := defaultPrefix
	if r.TableType == TableTypeUserSI {
		prefix = siPrefix
	}
	return prefix + hex.EncodeToString(encoded) + "*/ ", nil
}
