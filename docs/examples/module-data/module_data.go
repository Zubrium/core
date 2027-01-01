// Package moduledata demonstrates a compare-and-swap update of a Core record.
package moduledata

import (
	"context"

	presentation "github.com/Zubrium/core/v3/presentation/lib"
)

// Update reads the current revision and writes the replacement using CAS.
// A concurrent change is returned to the caller as a conflict.
func Update(ctx context.Context, store *presentation.ModuleDataStore, key presentation.ModuleDataKey, value presentation.ModuleDataValue) (presentation.ModuleDataRecord, error) {
	current, err := store.Get(ctx, key)
	if err != nil {
		return presentation.ModuleDataRecord{}, err
	}
	return store.Put(ctx, key, value, current.Revision)
}
