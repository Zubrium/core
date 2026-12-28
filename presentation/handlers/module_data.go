package handlers

import (
	"errors"

	appengine "github.com/Zubrium/core/v3/application/data"
	"github.com/Zubrium/core/v3/application/resource"
	"github.com/Zubrium/core/v3/domain/data"
)

var (
	ErrModuleDataOutcomeUnknown   = data.ErrOutcomeUnknown
	ErrModuleDataOverloaded       = resource.ErrOverloaded
	ErrModuleDataNotFound         = appengine.ErrModuleDataNotFound
	ErrModuleDataConflict         = appengine.ErrModuleDataConflict
	ErrModuleDataInvalid          = appengine.ErrModuleDataInvalid
	ErrModuleDataLimitExceeded    = appengine.ErrModuleDataLimitExceeded
	ErrModuleDataUnavailable      = appengine.ErrModuleDataUnavailable
	ErrModuleDataCapabilityIssued = errors.New("core module data capability already issued")
)

type SelectorType = appengine.SelectorType

const (
	SelectorString      = appengine.SelectorString
	SelectorNumber      = appengine.SelectorNumber
	SelectorBoolean     = appengine.SelectorBoolean
	SelectorStringArray = appengine.SelectorStringArray
)

type SelectorOperator = appengine.SelectorOperator

const (
	SelectorEqual    = appengine.SelectorEqual
	SelectorIn       = appengine.SelectorIn
	SelectorContains = appengine.SelectorContains
)

type SelectorField = appengine.SelectorField
type ModuleDataStorageMode = appengine.StorageMode

const (
	ModuleDataPersistent = appengine.StoragePersistent
	ModuleDataEphemeral  = appengine.StorageEphemeral
)

type ModuleDataReadPolicy = data.ReadPolicy

const ModuleDataReadStrong = data.ReadStrong
const ModuleDataReadYourWrites = data.ReadYourWrites
const ModuleDataReadBoundedStaleness = data.ReadBoundedStaleness

type ModuleDataRevision = data.Revision

func PersistentModuleDataRevision(n int64) (ModuleDataRevision, error) {
	return data.PersistentRevision(n)
}

var ErrModuleDataEventPaused = appengine.ErrEventPaused
var ErrModuleDataEventDeferred = appengine.ErrEventDeferred

type ModuleDataEventFailure = appengine.EventFailure

const ModuleDataEventTemporary = appengine.EventTemporary
const ModuleDataEventPermanent = appengine.EventPermanent

type ModuleDataPartialPage = data.PartialPage
type ModuleDataEventConfig = appengine.EventConfig
type ModuleDataEventRequest = appengine.EventRequest
type ModuleDataDurableEvent = appengine.DurableEvent
type ModuleDataCommitConfig = appengine.CommitConfig
type ModuleDataCommitToken = appengine.CommitToken
type ModuleDataCommitRequest = appengine.CommitRequest
type ModuleDataCommitResult = appengine.CommitResult
type ModuleDataCounterMode = appengine.CounterMode
type ModuleDataStripedCounterConfig = appengine.StripedCounterConfig

const ModuleDataCounterStrict = appengine.CounterStrict
const ModuleDataCounterStriped = appengine.CounterStriped

type ModuleDataCounterValue = appengine.CounterValue
type ModuleDataCounterConfig = appengine.CounterConfig
type ModuleDataKeyLimit = appengine.KeyLimitConfig
type ModuleDataReadCoalescing = appengine.ReadCoalescingConfig
type ModuleDataChangeWatch = appengine.ChangeWatchConfig
type ModuleDataRecordChange = appengine.RecordChange
type ModuleDataEventDeliveryConfig = appengine.EventDeliveryConfig
type ModuleDataEventPause = appengine.EventPause
type ModuleDataNamespace = appengine.ModuleDataNamespace
type ModuleDataDescriptor = appengine.ModuleDataDescriptor
type ModuleDataLimits = appengine.ModuleDataLimits
type ModuleDataKey = appengine.ModuleDataKey
type ModuleDataValue = appengine.ModuleDataValue
type ModuleDataRecord = appengine.ModuleDataRecord
type ModuleDataMutation = appengine.ModuleDataMutation
type ModuleDataSelector = appengine.ModuleDataSelector

// ModuleDataStore is a capability bound to one opaque owner ID and its declared
// namespaces. Its implementation is an application service with no database
// or storage dependency in the public Core contract.
type ModuleDataStore = appengine.Store

func ValidModuleDataLimits(limits ModuleDataLimits) bool {
	return appengine.ValidModuleDataLimits(limits)
}

// RegisterDataModule issues the owner-scoped data capability from the Core
// composition root after validating its declared contract.
func (r *Runtime) registerDataModule(descriptor ModuleDataDescriptor) (*ModuleDataStore, error) {
	if err := r.valid(); err != nil {
		return nil, err
	}
	if r.registry == nil {
		return nil, ErrModuleDataInvalid
	}
	if r.moduleDataRepository == nil {
		return nil, ErrModuleDataUnavailable
	}
	if err := r.registry.Lookup(descriptor.ModuleID); err != nil {
		return nil, ErrModuleDataInvalid
	}

	r.moduleDataMu.Lock()
	defer r.moduleDataMu.Unlock()
	if _, exists := r.moduleData[descriptor.ModuleID]; exists {
		return nil, ErrModuleDataCapabilityIssued
	}
	store, err := appengine.NewRuntimeStore(r.directory, r.moduleDataRepository, r.moduleDataMemory, descriptor, r.moduleDataLimits)
	if err != nil {
		return nil, err
	}
	if r.moduleData == nil {
		r.moduleData = make(map[string]struct{})
	}
	r.moduleData[descriptor.ModuleID] = struct{}{}
	return store, nil
}

type Placement = appengine.Placement
