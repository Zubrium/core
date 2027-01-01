package handlers

import (
	"context"

	appcoord "github.com/Zubrium/core/v3/application/coordination"

	hostconfig "github.com/Zubrium/core/v3/presentation/lib/config"
)

// Registry exposes only registration metadata to the composition root.
func (r *Runtime) Registry() *Registry {
	if r == nil {
		return nil
	}
	return r.registry
}

type DataRegistrationCapability interface {
	RegisterDataModule(ModuleDataDescriptor) (*ModuleDataStore, error)
}
type dataRegistration struct{ runtime *Runtime }

func (r *Runtime) Data() DataRegistrationCapability { return dataRegistration{r} }
func (c dataRegistration) RegisterDataModule(d ModuleDataDescriptor) (*ModuleDataStore, error) {
	return c.runtime.registerDataModule(d)
}

// CoordinatorCapability owns the Coordinator lifecycle and scoped clients.
type CoordinatorCapability interface {
	Start(context.Context, hostconfig.CoordinatorRuntimeConfig) error
	Activate(context.Context) error
	Ready() bool
	CheckStartup(context.Context) error
	Stop(context.Context) error
	Errors() <-chan error
	PoolHealth() []appcoord.PoolHealth
	Degradations() <-chan appcoord.PoolFailure
	WorkflowClient(string) (*WorkflowClient, error)
	WorkflowControl() (*WorkflowControl, error)
}
type coordinatorCapability struct{ runtime *Runtime }

func (r *Runtime) Coordinator() CoordinatorCapability { return coordinatorCapability{r} }
func (c coordinatorCapability) Start(ctx context.Context, cfg hostconfig.CoordinatorRuntimeConfig) error {
	return c.runtime.startCoordinator(ctx, cfg)
}
func (c coordinatorCapability) Activate(ctx context.Context) error {
	return c.runtime.activateCoordinator(ctx)
}
func (c coordinatorCapability) Ready() bool { return c.runtime.coordinatorReady() }
func (c coordinatorCapability) CheckStartup(ctx context.Context) error {
	return c.runtime.coordinatorStartupReady(ctx)
}
func (c coordinatorCapability) Stop(ctx context.Context) error { return c.runtime.stopCoordinator(ctx) }
func (c coordinatorCapability) Errors() <-chan error           { return c.runtime.coordinatorErrors() }
func (c coordinatorCapability) PoolHealth() []appcoord.PoolHealth {
	if service := c.runtime.coordinatorService(); service != nil {
		return service.PoolHealth()
	}
	return nil
}
func (c coordinatorCapability) Degradations() <-chan appcoord.PoolFailure {
	if service := c.runtime.coordinatorService(); service != nil {
		return service.Degradations()
	}
	return nil
}
func (c coordinatorCapability) WorkflowClient(class string) (*WorkflowClient, error) {
	if class == appcoord.PartitionTaskClass {
		return nil, ErrCoordinatorInvalid
	}
	return c.runtime.newWorkflowClient(class)
}
func (c coordinatorCapability) WorkflowControl() (*WorkflowControl, error) {
	return c.runtime.newWorkflowControl()
}
