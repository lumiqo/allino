package allino

import (
	"context"
	"time"
)

// Persist acceptance under the job lease so retries and dependency wakeups see
// the accepted generation. A crash before this write repeats the loss callback.
func (t *sqlJobTask) mutateSession(ctx context.Context, ref SessionRef) error {
	result, err := t.strategy.db.ExecContext(ctx, `UPDATE executions SET session_context=? WHERE key=? AND status=1 AND lease_token=? AND leased_until>?`, encodeSessionRef(&ref), t.key, t.leaseToken, time.Now())
	if err != nil {
		return err
	}
	return requireLeaseMutation(result, nil)
}
