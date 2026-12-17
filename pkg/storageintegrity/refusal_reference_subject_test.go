package storageintegrity

func newRefusalReferenceSubject() refusalReferenceSubject {
	return refusalReferenceSubject{
		accountQuota: AccountQuotaExceededMessage,
		writeBudget:  WriteBudgetExceededMessage,
		tableRefused: TableRefusedMessage,
		byTable: []refTableMessage{
			{"TableActivatingMessage", TableActivatingMessage},
			{"TableNoLongerAcceptsWritesMessage", TableNoLongerAcceptsWritesMessage},
			{"SourceUnavailableMessage", SourceUnavailableMessage},
			{"IndexerQuarantinedMessage", IndexerQuarantinedMessage},
			{"VerifiersUnavailableMessage", VerifiersUnavailableMessage},
			{"CopiesBackpressureMessage", CopiesBackpressureMessage},
		},
		matchers: []refMatcher{
			{"IsWriteBudgetExceededMessage", IsWriteBudgetExceededMessage},
			{"IsTableActivatingMessage", IsTableActivatingMessage},
			{"IsTableNoLongerAcceptsWritesMessage", IsTableNoLongerAcceptsWritesMessage},
			{"IsSourceUnavailableMessage", IsSourceUnavailableMessage},
			{"IsIndexerQuarantinedMessage", IsIndexerQuarantinedMessage},
			{"IsIndexerQuarantinedReadMessage", IsIndexerQuarantinedReadMessage},
			{"IsVerifiersUnavailableMessage", IsVerifiersUnavailableMessage},
			{"IsCopiesBackpressureMessage", IsCopiesBackpressureMessage},
		},
		keepsSession: KeepsSessionOnIngressRefusal,
		mark:         MarkUnspentIfSigned,
	}
}
