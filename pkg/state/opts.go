// SPDX-License-Identifier: Apache-2.0

package state

import "database/sql/driver"

type StateOpt func(s *State)

// WithPgrollVersion sets the version of `pgroll` that is constructing the State
// instance
func WithPgrollVersion(version string) StateOpt {
	return func(s *State) {
		s.pgrollVersion = version
	}
}

// WithConnector configures State to open database connections through
// connector instead of dialing pgURL with lib/pq. pgURL is ignored when
// connector is non-nil. pgroll initializes search_path, application_name, and
// pgroll.no_inferred_migrations on every connection; callers retain ownership of
// connector (including io.Closer if implemented).
func WithConnector(connector driver.Connector) StateOpt {
	return func(s *State) {
		s.connector = connector
	}
}
