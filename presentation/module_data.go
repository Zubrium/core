package presentation

import (
	"github.com/Zubrium/core/v3/presentation/handlers"
)

var ErrModuleDataOutcomeUnknown = handlers.ErrModuleDataOutcomeUnknown
var ErrModuleDataOverloaded = handlers.ErrModuleDataOverloaded
var ErrModuleDataNotFound = handlers.ErrModuleDataNotFound
var ErrModuleDataConflict = handlers.ErrModuleDataConflict
var ErrModuleDataInvalid = handlers.ErrModuleDataInvalid
var ErrModuleDataLimitExceeded = handlers.ErrModuleDataLimitExceeded
var ErrModuleDataUnavailable = handlers.ErrModuleDataUnavailable
var ErrModuleDataCapabilityIssued = handlers.ErrModuleDataCapabilityIssued

type SelectorType = handlers.SelectorType

const SelectorString = handlers.SelectorString
const SelectorNumber = handlers.SelectorNumber
const SelectorBoolean = handlers.SelectorBoolean
const SelectorStringArray = handlers.SelectorStringArray

type SelectorOperator = handlers.SelectorOperator

const SelectorEqual = handlers.SelectorEqual
const SelectorIn = handlers.SelectorIn
const SelectorContains = handlers.SelectorContains

type SelectorField = handlers.SelectorField
type ModuleDataStorageMode = handlers.ModuleDataStorageMode

const ModuleDataPersistent = handlers.ModuleDataPersistent
const ModuleDataEphemeral = handlers.ModuleDataEphemeral

type ModuleDataReadPolicy = handlers.ModuleDataReadPolicy

const ModuleDataReadStrong = handlers.ModuleDataReadStrong
const ModuleDataReadYourWrites = handlers.ModuleDataReadYourWrites
const ModuleDataReadBoundedStaleness = handlers.ModuleDataReadBoundedStaleness

type ModuleDataRevision = handlers.ModuleDataRevision

func PersistentModuleDataRevision(n int64) (ModuleDataRevision, error) {
	return handlers.PersistentModuleDataRevision(n)
}

var ErrModuleDataEventPaused = handlers.ErrModuleDataEventPaused
var ErrModuleDataEventDeferred = handlers.ErrModuleDataEventDeferred

type ModuleDataEventFailure = handlers.ModuleDataEventFailure

const ModuleDataEventTemporary = handlers.ModuleDataEventTemporary
const ModuleDataEventPermanent = handlers.ModuleDataEventPermanent

type ModuleDataPartialPage = handlers.ModuleDataPartialPage
type ModuleDataEventConfig = handlers.ModuleDataEventConfig
type ModuleDataEventRequest = handlers.ModuleDataEventRequest
type ModuleDataDurableEvent = handlers.ModuleDataDurableEvent
type ModuleDataCommitConfig = handlers.ModuleDataCommitConfig
type ModuleDataCommitToken = handlers.ModuleDataCommitToken
type ModuleDataCommitRequest = handlers.ModuleDataCommitRequest
type ModuleDataCommitResult = handlers.ModuleDataCommitResult
type ModuleDataCounterMode = handlers.ModuleDataCounterMode
type ModuleDataStripedCounterConfig = handlers.ModuleDataStripedCounterConfig

const ModuleDataCounterStrict = handlers.ModuleDataCounterStrict
const ModuleDataCounterStriped = handlers.ModuleDataCounterStriped

type ModuleDataCounterValue = handlers.ModuleDataCounterValue
type ModuleDataCounterConfig = handlers.ModuleDataCounterConfig
type ModuleDataKeyLimit = handlers.ModuleDataKeyLimit
type ModuleDataNamespace = handlers.ModuleDataNamespace
type ModuleDataReadCoalescing = handlers.ModuleDataReadCoalescing
type ModuleDataChangeWatch = handlers.ModuleDataChangeWatch
type ModuleDataRecordChange = handlers.ModuleDataRecordChange
type ModuleDataEventDeliveryConfig = handlers.ModuleDataEventDeliveryConfig
type ModuleDataEventPause = handlers.ModuleDataEventPause
type ModuleDataDescriptor = handlers.ModuleDataDescriptor
type ModuleDataLimits = handlers.ModuleDataLimits
type ModuleDataKey = handlers.ModuleDataKey
type ModuleDataValue = handlers.ModuleDataValue
type ModuleDataRecord = handlers.ModuleDataRecord
type ModuleDataMutation = handlers.ModuleDataMutation
type ModuleDataSelector = handlers.ModuleDataSelector
type ModuleDataStore = handlers.ModuleDataStore

func ValidModuleDataLimits(limits ModuleDataLimits) bool {
	return handlers.ValidModuleDataLimits(limits)
}

type Placement = handlers.Placement
