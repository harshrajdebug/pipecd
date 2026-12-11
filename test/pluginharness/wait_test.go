// Copyright 2026 The PipeCD Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package pluginharness

import (
	"context"
	"testing"
	"time"

	"github.com/pipe-cd/pipecd/pkg/model"
	"github.com/pipe-cd/pipecd/pkg/plugin/api/v1alpha1/deployment"
)

const waitAppConfig = `apiVersion: pipecd.dev/v1beta1
kind: Application
spec:
  name: app-1
  pipeline:
    stages:
      - name: WAIT
        with:
          duration: 6s
`

func waitStageRequest(t *testing.T, d string) *deployment.ExecuteStageRequest {
	src := NewSource(t.TempDir(), waitAppConfig)
	return &deployment.ExecuteStageRequest{Input: &deployment.ExecutePluginInput{
		RunningDeploymentSource: src,
		TargetDeploymentSource:  src,
		Deployment:              NewDeployment("d1"),
		Stage:                   NewStage("s1", "WAIT"),
		StageConfig:             []byte(`{"duration":"` + d + `"}`),
	}}
}

func TestWaitPluginRunsThroughGRPC(t *testing.T) {
	bin := BuildPlugin(t, "../../pkg/app/pipedv1/plugin/wait")
	h := New(t)
	p := h.Start(bin, PluginConfig{Name: "wait"})

	stages, err := p.Deployment.FetchDefinedStages(context.Background(), &deployment.FetchDefinedStagesRequest{})
	if err != nil || len(stages.Stages) != 1 || stages.Stages[0] != "WAIT" {
		t.Fatalf("FetchDefinedStages = %v, %v", stages, err)
	}

	resp, err := p.Deployment.ExecuteStage(context.Background(), waitStageRequest(t, "1s"))
	if err != nil {
		t.Fatal(err)
	}
	if resp.Status != model.StageStatus_STAGE_SUCCESS {
		t.Fatalf("status = %v, logs = %q", resp.Status, h.Piped.Logs("d1", "s1"))
	}
	if len(h.Piped.Logs("d1", "s1")) == 0 {
		t.Fatal("plugin reported no stage logs to piped")
	}
}

// The WAIT stage keeps its start time in stage metadata so a restarted plugin
// resumes the wait. Kill the plugin process mid-stage, start a new one, and
// check the second run waits only for what is left.
func TestWaitPluginResumesAfterRestart(t *testing.T) {
	bin := BuildPlugin(t, "../../pkg/app/pipedv1/plugin/wait")
	h := New(t)

	first := h.Start(bin, PluginConfig{Name: "wait"})
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { _, err := first.Deployment.ExecuteStage(ctx, waitStageRequest(t, "6s")); errc <- err }()
	time.Sleep(3 * time.Second)
	first.Stop()
	cancel()
	<-errc

	second := h.Start(bin, PluginConfig{Name: "wait"})
	start := time.Now()
	resp, err := second.Deployment.ExecuteStage(context.Background(), waitStageRequest(t, "6s"))
	if err != nil {
		t.Fatal(err)
	}
	if resp.Status != model.StageStatus_STAGE_SUCCESS {
		t.Fatalf("status = %v", resp.Status)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("restarted WAIT took %v, want the remaining ~3s (start time was not resumed); logs = %q", took, h.Piped.Logs("d1", "s1"))
	}
}
