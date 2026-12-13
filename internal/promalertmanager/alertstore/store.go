package alertstore

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/prometheus/alertmanager/cluster/clusterpb"
)

// ErrNotFound is returned for missing bucket objects.
var ErrNotFound = errors.New("alertmanager storage object not found")

// ConfigDecodeError distinguishes a malformed object from a failed read.
type ConfigDecodeError struct {
	Tenant string
	Err    error
}

func (e *ConfigDecodeError) Error() string {
	return fmt.Sprintf("failed to deserialize alertmanager config for user %s: %v", e.Tenant, e.Err)
}

func (e *ConfigDecodeError) Unwrap() error { return e.Err }

type Bucket interface {
	Get(context.Context, string) ([]byte, error)
	Put(context.Context, string, []byte) error
	Delete(context.Context, string) error
}

type Store struct {
	Bucket Bucket
}

func (s Store) GetConfig(ctx context.Context, id string) (Config, error) {
	if err := ValidateTenant(id); err != nil {
		return Config{}, err
	}
	data, err := s.Bucket.Get(ctx, "alerts/"+id)
	if err != nil {
		return Config{}, err
	}
	config, err := DecodeConfig(data)
	if err != nil {
		return Config{}, &ConfigDecodeError{Tenant: id, Err: err}
	}
	return config, nil
}

func (s Store) PutConfig(ctx context.Context, config Config) error {
	if err := ValidateTenant(config.Tenant); err != nil {
		return err
	}
	return s.Bucket.Put(ctx, "alerts/"+config.Tenant, config.Encode())
}

func (s Store) DeleteConfig(ctx context.Context, id string) error {
	if err := ValidateTenant(id); err != nil {
		return err
	}
	err := s.Bucket.Delete(ctx, "alerts/"+id)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	return err
}

func (s Store) GetFullState(ctx context.Context, id string) (*clusterpb.FullState, error) {
	if err := ValidateTenant(id); err != nil {
		return nil, err
	}
	data, err := s.Bucket.Get(ctx, "alertmanager/"+id+"/fullstate")
	if err != nil {
		return nil, err
	}
	return DecodeFullState(data)
}

// ValidateTenant implements Mimir's tenant key constraints.
func ValidateTenant(id string) error {
	for i := range len(id) {
		c := id[i]
		if !strings.ContainsRune("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789!-_.*'()", rune(c)) {
			return fmt.Errorf("tenant ID '%s' contains unsupported character '%c'", id, c)
		}
	}
	switch {
	case len(id) > 150:
		return errors.New("tenant ID is too long: max 150 characters")
	case id == "." || id == "..":
		return errors.New("tenant ID is '.' or '..'")
	case id == "":
		return errors.New("no org id")
	}
	return nil
}
