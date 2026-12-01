package config

import "fmt"

// The replicated state and the client's transactions (execution/execution.go,
// client/send.go). Every transaction is a transfer of 1 between two accounts:
// SmallBank's SendPayment. The state is a fixed set of balances, so a checkpoint
// is a copy of one array.
//
//   - accounts: how many accounts (customers under checking_savings) the state
//     holds. Default 26, the dummy workload's account count.
//   - account_access: how the client picks the two accounts of transaction id.
//     "cyclic" (default) sends id%N to (id+1)%N, the dummy workload's pattern;
//     "uniform" draws two distinct accounts per transaction from a per-client
//     seeded generator
//   - account_schema: "single" (default) holds one balance per account; under
//     "checking_savings" each customer has a checking and a savings balance, as in
//     SmallBank, so the state is 2N balances.
//

const (
	AccountAccessCyclic  = "cyclic"
	AccountAccessUniform = "uniform"

	AccountSchemaSingle          = "single"
	AccountSchemaCheckingSavings = "checking_savings"

	defaultAccounts = 26
)

// AccountCount is the number of accounts (customers under checking_savings).
func (c *Config) AccountCount() int {
	if c.Accounts == 0 {
		return defaultAccounts
	}
	return c.Accounts
}

// AccountAccessMode is account_access, "cyclic" when unset.
func (c *Config) AccountAccessMode() string {
	if c.AccountAccess == "" {
		return AccountAccessCyclic
	}
	return c.AccountAccess
}

// AccountSchemaName is account_schema, "single" when unset.
func (c *Config) AccountSchemaName() string {
	if c.AccountSchema == "" {
		return AccountSchemaSingle
	}
	return c.AccountSchema
}

func (c *Config) ValidateWorkload() error {
	if c.Accounts < 0 || (c.Accounts > 0 && c.Accounts < 2) {
		return fmt.Errorf("accounts must be at least 2 (a transfer needs two), got %d", c.Accounts)
	}
	switch c.AccountAccessMode() {
	case AccountAccessCyclic, AccountAccessUniform:
	default:
		return fmt.Errorf("account_access must be %q or %q, got %q", AccountAccessCyclic, AccountAccessUniform, c.AccountAccess)
	}
	switch c.AccountSchemaName() {
	case AccountSchemaSingle, AccountSchemaCheckingSavings:
	default:
		return fmt.Errorf("account_schema must be %q or %q, got %q", AccountSchemaSingle, AccountSchemaCheckingSavings, c.AccountSchema)
	}
	return nil
}
