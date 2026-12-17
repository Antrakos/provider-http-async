/*
Copyright 2020 The Crossplane Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"time"

	"github.com/crossplane/crossplane-runtime/v2/pkg/controller"
	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/Antrakos/provider-http-async/internal/controller/cluster"
	"github.com/Antrakos/provider-http-async/internal/controller/namespaced"
)

// SetupGated creates all HTTP Async controllers with safe-start support and adds them to
// the supplied manager.
func SetupGated(mgr ctrl.Manager, o controller.Options, pollJitter time.Duration) error {
	timeout := 5 * time.Minute
	for _, setup := range []func(ctrl.Manager, controller.Options, time.Duration, time.Duration) error{
		cluster.SetupGated,
		namespaced.SetupGated,
	} {
		if err := setup(mgr, o, timeout, pollJitter); err != nil {
			return err
		}
	}
	return nil
}
