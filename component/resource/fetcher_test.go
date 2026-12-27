package resource

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/utils"
	P "github.com/metacubex/mihomo/constant/provider"
)

type fakeVehicle struct {
	read  func(ctx context.Context) ([]byte, utils.HashType, error)
	wrote atomic.Bool
}

func (v *fakeVehicle) Read(ctx context.Context, _ utils.HashType) ([]byte, utils.HashType, error) {
	return v.read(ctx)
}
func (v *fakeVehicle) Write([]byte) error { v.wrote.Store(true); return nil }
func (v *fakeVehicle) Path() string       { return "fake" }
func (v *fakeVehicle) Url() string        { return "https://example.test/fake" }
func (v *fakeVehicle) Proxy() string      { return "" }
func (v *fakeVehicle) Type() P.VehicleType {
	return P.HTTP
}

func TestFetcherUpdateContextCancelsDownload(t *testing.T) {
	started := make(chan struct{})
	vehicle := &fakeVehicle{read: func(ctx context.Context) ([]byte, utils.HashType, error) {
		close(started)
		<-ctx.Done()
		return nil, utils.HashType{}, ctx.Err()
	}}
	updated := atomic.Bool{}
	fetcher := NewFetcher[string]("test", time.Hour, vehicle, nil,
		func(buf []byte) (string, error) { return string(buf), nil },
		func(string) { updated.Store(true) })

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, _, err := fetcher.UpdateContext(ctx)
		done <- err
	}()
	<-started
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("cancelled update reported success")
		}
	case <-time.After(time.Second):
		t.Fatal("update kept running after context cancellation")
	}
	if vehicle.wrote.Load() || updated.Load() {
		t.Fatal("cancelled update wrote the vehicle file or swapped contents")
	}
	if fetcher.backoff.Attempt() != 0 {
		t.Fatal("cancelled update fed the pull-loop backoff")
	}
}

func TestFetcherUpdateContextStopsWriteAfterDownload(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	vehicle := &fakeVehicle{read: func(context.Context) ([]byte, utils.HashType, error) {
		cancel() // shutdown lands as the download finishes
		buf := []byte("payload")
		return buf, utils.MakeHash(buf), nil
	}}
	updated := atomic.Bool{}
	fetcher := NewFetcher[string]("test", time.Hour, vehicle, nil,
		func(buf []byte) (string, error) { return string(buf), nil },
		func(string) { updated.Store(true) })

	if _, _, err := fetcher.UpdateContext(ctx); err == nil {
		t.Fatal("update cancelled after download reported success")
	}
	if vehicle.wrote.Load() || updated.Load() {
		t.Fatal("update cancelled after download still wrote or swapped contents")
	}
}
