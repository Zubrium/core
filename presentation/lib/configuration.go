package lib

import (
	"encoding/json"
	"github.com/Zubrium/core/v3/presentation/lib/handlers"
)

type Configuration = handlers.Configuration
type ConfigurationOptions = handlers.ConfigurationOptions
type ConfigurationListener = handlers.ConfigurationListener
type ConfigurationDescriptor = handlers.ConfigurationDescriptor
type ConfigurationField = handlers.ConfigurationField
type ConfigurationAccess = handlers.ConfigurationAccess
type ConfigurationHandler = handlers.ConfigurationHandler
type ConfigurationActual = handlers.ConfigurationActual
type ConfigurationChange = handlers.ConfigurationChange
type ConfigurationDiagnostic = handlers.ConfigurationDiagnostic
type ConfigurationReceipt = handlers.ConfigurationReceipt
type ConfigurationReconciler = handlers.ConfigurationReconciler
type ConfigurationReconciliation = handlers.ConfigurationReconciliation

var ErrConfigurationRejected = handlers.ErrConfigurationRejected

// ConfigurationSchema constructs the canonical JSON Schema for a field mapping.
func ConfigurationSchema(fields map[string]ConfigurationField) (json.RawMessage, error) {
	return handlers.ConfigurationSchema(fields)
}
