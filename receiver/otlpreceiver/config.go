// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package otlpreceiver // import "go.opentelemetry.io/collector/receiver/otlpreceiver"

import (
	"go.opentelemetry.io/collector/config/confignet"
	"errors"
	"fmt"
	"net/url"
	"path"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configgrpc"
	"go.opentelemetry.io/collector/config/confighttp"
	"go.opentelemetry.io/collector/confmap"
)

const (
	// Protocol values.
	protoGRPC = "protocols::grpc"
	protoHTTP = "protocols::http"
	
)

type HTTPConfig struct {
	*confighttp.ServerConfig `mapstructure:",squash"`

	// The URL path to receive traces on. If omitted "/v1/traces" will be used.
	TracesURLPath string `mapstructure:"traces_url_path,omitempty"`

	// The URL path to receive metrics on. If omitted "/v1/metrics" will be used.
	MetricsURLPath string `mapstructure:"metrics_url_path,omitempty"`

	// The URL path to receive logs on. If omitted "/v1/logs" will be used.
	LogsURLPath string `mapstructure:"logs_url_path,omitempty"`
}

// Protocols is the configuration for the supported protocols.
type Protocols struct {
	GRPC *configgrpc.ServerConfig `mapstructure:"grpc"`
	HTTP *HTTPConfig              `mapstructure:"http"`
}

// serverWrappers holds optional server wrappers for embedded use cases.
// When set, the receiver will not create its own GRPC server but will
// instead populate these wrappers with the receiver implementations.
type serverWrappers struct {
	trace  *TraceServerWrapper
	metric *MetricServerWrapper
	log    *LogServerWrapper
}

// Config defines configuration for OTLP receiver.
type Config struct {
	// Protocols is the configuration for the supported protocols, currently gRPC and HTTP (Proto and JSON).
	Protocols `mapstructure:"protocols"`
	
	// serverWrappers are optional wrappers for embedding the receiver in an existing GRPC server.
	// This is not exposed in config - it's set programmatically via WithServerWrappers option.
	serverWrappers *serverWrappers
}

var _ component.Config = (*Config)(nil)
var _ confmap.Unmarshaler = (*Config)(nil)

// Validate checks the receiver configuration is valid
func (cfg *Config) Validate() error {
	// If using server wrappers, protocols are not required
	if cfg.serverWrappers != nil {
		return nil
	}
	
	if cfg.GRPC == nil && cfg.HTTP == nil {
		return errors.New("must specify at least one protocol when using the OTLP receiver")
	}
	return nil
}

// Unmarshal a confmap.Conf into the config struct.
func (cfg *Config) Unmarshal(conf *confmap.Conf) error {
	if err := conf.Unmarshal(cfg); err != nil {
		return err
	}

	if !conf.IsSet(protoGRPC) {
		cfg.GRPC = nil
	} else {
		if cfg.GRPC.NetAddr.Transport == "" {
			cfg.GRPC.NetAddr.Transport = confignet.TransportTypeTCP
		}
	}

	if !conf.IsSet(protoHTTP) {
		cfg.HTTP = nil
	} else {
		if cfg.HTTP.TracesURLPath == "" {
			cfg.HTTP.TracesURLPath = defaultTracesURLPath
		}

		// Ensure HTTP.TracesURLPath starts with /
		if !path.IsAbs(cfg.HTTP.TracesURLPath) {
			cfg.HTTP.TracesURLPath = "/" + cfg.HTTP.TracesURLPath
		}
		// Ensure HTTP.TracesURLPath contains version
		if _, err := url.Parse(cfg.HTTP.TracesURLPath); err != nil {
			return fmt.Errorf("HTTP.TracesURLPath must be a valid URL path: %w", err)
		}

		if cfg.HTTP.MetricsURLPath == "" {
			cfg.HTTP.MetricsURLPath = defaultMetricsURLPath
		}

		// Ensure HTTP.MetricsURLPath starts with /
		if !path.IsAbs(cfg.HTTP.MetricsURLPath) {
			cfg.HTTP.MetricsURLPath = "/" + cfg.HTTP.MetricsURLPath
		}
		// Ensure HTTP.MetricsURLPath contains version
		if _, err := url.Parse(cfg.HTTP.MetricsURLPath); err != nil {
			return fmt.Errorf("HTTP.MetricsURLPath must be a valid URL path: %w", err)
		}

		if cfg.HTTP.LogsURLPath == "" {
			cfg.HTTP.LogsURLPath = defaultLogsURLPath
		}

		// Ensure HTTP.LogsURLPath starts with /
		if !path.IsAbs(cfg.HTTP.LogsURLPath) {
			cfg.HTTP.LogsURLPath = "/" + cfg.HTTP.LogsURLPath
		}
		// Ensure HTTP.LogsURLPath contains version
		if _, err := url.Parse(cfg.HTTP.LogsURLPath); err != nil {
			return fmt.Errorf("HTTP.LogsURLPath must be a valid URL path: %w", err)
		}
	}

	return nil
}
