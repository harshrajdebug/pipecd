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
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/pipe-cd/pipecd/pkg/model"
	"github.com/pipe-cd/pipecd/pkg/plugin/api/v1alpha1/common"
	"github.com/pipe-cd/pipecd/pkg/plugin/api/v1alpha1/deployment"
	"github.com/pipe-cd/pipecd/pkg/plugin/api/v1alpha1/livestate"
	"github.com/pipe-cd/pipecd/pkg/plugin/api/v1alpha1/planpreview"
)

var contractPlugins = []string{"analysis", "cloudrun", "ecs", "kubernetes", "kubernetes_multicluster", "scriptrun", "terraform", "wait", "waitapproval"}

// deployTargetConfigs holds the smallest valid deploy target config per plugin.
var deployTargetConfigs = map[string]string{
	"ecs":      `{"region":"us-east-1"}`,
	"cloudrun": `{"project":"harness","region":"us-central1"}`,
}

func appConfig(plugin string) string {
	return fmt.Sprintf(`apiVersion: pipecd.dev/v1beta1
kind: Application
spec:
  name: app-1
  plugins:
    %s: {}
`, plugin)
}

type outcome struct {
	name, result string
}

// call runs one RPC and classifies what happened to the plugin process.
func call(p *Plugin, timeout time.Duration, f func(ctx context.Context) (string, error)) string {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	detail, err := f(ctx)
	time.Sleep(300 * time.Millisecond)
	switch {
	case p.Exited():
		return "CRASH"
	case err == nil && detail != "":
		return "ok " + detail
	case err == nil:
		return "ok"
	case errors.Is(ctx.Err(), context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded:
		return "HANG"
	default:
		return "err:" + status.Code(err).String()
	}
}

func panicLine(out string) string {
	for _, l := range strings.Split(out, "\n") {
		if strings.HasPrefix(l, "panic:") {
			return l
		}
	}
	return ""
}

// TestPluginContract sends edge-case requests through every plugin service of
// every plugin in this repository and reports any request that kills the
// plugin process. A dead plugin is not restarted by piped.
func TestPluginContract(t *testing.T) {
	if os.Getenv("PLUGIN_CONTRACT") == "" {
		t.Skip("set PLUGIN_CONTRACT=1 to run")
	}
	only := os.Getenv("PLUGIN_CONTRACT_ONLY")
	skip := os.Getenv("PLUGIN_CONTRACT_SKIP")
	report := map[string][]outcome{}
	if os.Getenv("KUBEBUILDER_ASSETS") != "" {
		kc := startEnvtest(t)
		deployTargetConfigs["kubernetes"] = fmt.Sprintf(`{"kubeConfigPath":%q}`, kc)
		deployTargetConfigs["kubernetes_multicluster"] = fmt.Sprintf(`{"kubeConfigPath":%q}`, kc)
	}
	var crashes []string
	for _, name := range contractPlugins {
		if (only != "" && only != name) || strings.Contains(","+skip+",", ","+name+",") {
			continue
		}
		name := name
		bin := BuildPlugin(t, "../../pkg/app/pipedv1/plugin/"+name)
		h := New(t)
		dtc := deployTargetConfigs[name]
		if dtc == "" {
			dtc = "{}"
		}
		cfg := PluginConfig{Name: name, DeployTargets: []json.RawMessage{json.RawMessage(`{"name":"dt-1","config":` + dtc + `}`)}}
		p, err := h.TryStart(bin, cfg)
		if err != nil {
			t.Errorf("%s did not start: %v", name, firstLines(err.Error(), 12))
			report[name] = append(report[name], outcome{"start", "START-FAIL"})
			continue
		}

		var stagesResp *deployment.FetchDefinedStagesResponse
		stagesResp, err = p.Deployment.FetchDefinedStages(context.Background(), &deployment.FetchDefinedStagesRequest{})
		if err != nil {
			t.Fatalf("%s: FetchDefinedStages: %v", name, err)
		}
		stages := stagesResp.Stages
		src := func() *common.DeploymentSource { return NewSource(t.TempDir(), appConfig(name)) }

		type tc struct {
			name    string
			timeout time.Duration
			f       func(ctx context.Context) (string, error)
		}
		cases := []tc{
			{"DetermineVersions/first-deploy", 20 * time.Second, func(ctx context.Context) (string, error) {
				_, err := p.Deployment.DetermineVersions(ctx, &deployment.DetermineVersionsRequest{Input: &deployment.PlanPluginInput{Deployment: NewDeployment("d1"), TargetDeploymentSource: src()}})
				return "", err
			}},
			{"DetermineStrategy/first-deploy", 20 * time.Second, func(ctx context.Context) (string, error) {
				_, err := p.Deployment.DetermineStrategy(ctx, &deployment.DetermineStrategyRequest{Input: &deployment.PlanPluginInput{Deployment: NewDeployment("d1"), TargetDeploymentSource: src()}})
				return "", err
			}},
			{"DetermineStrategy/same-source", 20 * time.Second, func(ctx context.Context) (string, error) {
				s := src()
				_, err := p.Deployment.DetermineStrategy(ctx, &deployment.DetermineStrategyRequest{Input: &deployment.PlanPluginInput{Deployment: NewDeployment("d1"), RunningDeploymentSource: s, TargetDeploymentSource: s}})
				return "", err
			}},
			{"BuildQuickSyncStages/rollback", 20 * time.Second, func(ctx context.Context) (string, error) {
				_, err := p.Deployment.BuildQuickSyncStages(ctx, &deployment.BuildQuickSyncStagesRequest{Rollback: true})
				return "", err
			}},
			{"BuildPipelineSyncStages/empty-rollback", 20 * time.Second, func(ctx context.Context) (string, error) {
				_, err := p.Deployment.BuildPipelineSyncStages(ctx, &deployment.BuildPipelineSyncStagesRequest{Rollback: true})
				return "", err
			}},
			{"BuildPipelineSyncStages/all-stages-rollback", 20 * time.Second, func(ctx context.Context) (string, error) {
				req := &deployment.BuildPipelineSyncStagesRequest{Rollback: true}
				for i, s := range stages {
					req.Stages = append(req.Stages, &deployment.BuildPipelineSyncStagesRequest_StageConfig{Name: s, Index: int32(i), Config: []byte(`{}`)})
				}
				_, err := p.Deployment.BuildPipelineSyncStages(ctx, req)
				return "", err
			}},
			{"ExecuteStage/unknown-stage", 20 * time.Second, func(ctx context.Context) (string, error) {
				_, err := p.Deployment.ExecuteStage(ctx, &deployment.ExecuteStageRequest{Input: &deployment.ExecutePluginInput{Deployment: NewDeployment("d1"), Stage: NewStage("s1", "NOT_A_STAGE"), StageConfig: []byte(`{}`), TargetDeploymentSource: src(), RunningDeploymentSource: src()}})
				return "", err
			}},
			{"GetLivestate/no-targets", 20 * time.Second, func(ctx context.Context) (string, error) {
				_, err := p.Livestate.GetLivestate(ctx, &livestate.GetLivestateRequest{PipedId: "piped-1", ApplicationId: "app-1", ApplicationName: "app-1", DeploySource: src()})
				return "", err
			}},
			{"GetLivestate/unknown-target", 20 * time.Second, func(ctx context.Context) (string, error) {
				_, err := p.Livestate.GetLivestate(ctx, &livestate.GetLivestateRequest{PipedId: "piped-1", ApplicationId: "app-1", ApplicationName: "app-1", DeploySource: src(), DeployTargets: []string{"missing"}})
				return "", err
			}},
			{"GetPlanPreview/first-deploy", 20 * time.Second, func(ctx context.Context) (string, error) {
				_, err := p.PlanPreview.GetPlanPreview(ctx, &planpreview.GetPlanPreviewRequest{ApplicationId: "app-1", ApplicationName: "app-1", PipedId: "piped-1", DeployTargets: []string{"dt-1"}, TargetDeploymentSource: src()})
				return "", err
			}},
		}
		for _, s := range stages {
			s := s
			for _, v := range []struct {
				label       string
				cfg         string
				running, dt bool
			}{
				{"empty-config/first-deploy/no-target", "", false, false},
				{"{}-config/with-running/no-target", "{}", true, false},
				{"{}-config/first-deploy/target", "{}", false, true},
				{"{}-config/with-running/target", "{}", true, true},
			} {
				v := v
				cases = append(cases, tc{"ExecuteStage/" + s + "/" + v.label, 25 * time.Second, func(ctx context.Context) (string, error) {
					d := NewDeployment("d1")
					if v.dt {
						d.DeployTargetsByPlugin = map[string]*model.DeployTargets{name: {DeployTargets: []string{"dt-1"}}}
					}
					in := &deployment.ExecutePluginInput{Deployment: d, Stage: NewStage("s-"+s, s), StageConfig: []byte(v.cfg), TargetDeploymentSource: src()}
					if v.running {
						in.RunningDeploymentSource = src()
					}
					resp, err := p.Deployment.ExecuteStage(ctx, &deployment.ExecuteStageRequest{Input: in})
					return strings.TrimPrefix(resp.GetStatus().String(), "STAGE_"), err
				}})
			}
		}

		for _, c := range cases {
			r := call(p, c.timeout, c.f)
			if r == "CRASH" {
				pl := panicLine(p.Output())
				crashes = append(crashes, fmt.Sprintf("%s %s: %s", name, c.name, pl))
				t.Logf("CRASH %s %s\n%s", name, c.name, tail(p.Output(), 25))
				if p, err = h.TryStart(bin, cfg); err != nil {
					t.Fatalf("%s did not restart: %v", name, err)
				}
			}
			report[name] = append(report[name], outcome{c.name, r})
		}
	}

	names := make([]string, 0, len(report))
	for n := range report {
		names = append(names, n)
	}
	sort.Strings(names)
	var b strings.Builder
	for _, n := range names {
		for _, o := range report[n] {
			fmt.Fprintf(&b, "%-24s %-60s %s\n", n, o.name, o.result)
		}
	}
	t.Logf("contract matrix:\n%s", b.String())
	if len(crashes) > 0 {
		t.Errorf("%d request(s) killed a plugin process:\n%s", len(crashes), strings.Join(crashes, "\n"))
	}
}

func firstLines(s string, n int) string {
	lines := strings.Split(s, "\n")
	if len(lines) > n {
		lines = lines[:n]
	}
	return strings.Join(lines, "\n")
}

func tail(s string, n int) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}

// startEnvtest runs a local kube-apiserver and returns a kubeconfig file for it.
func startEnvtest(t *testing.T) string {
	env := &envtest.Environment{}
	cfg, err := env.Start()
	if err != nil {
		t.Fatalf("envtest: %v", err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	kc := clientcmdapi.NewConfig()
	kc.Clusters["envtest"] = &clientcmdapi.Cluster{Server: cfg.Host, CertificateAuthorityData: cfg.CAData}
	kc.AuthInfos["envtest"] = &clientcmdapi.AuthInfo{ClientCertificateData: cfg.CertData, ClientKeyData: cfg.KeyData}
	kc.Contexts["envtest"] = &clientcmdapi.Context{Cluster: "envtest", AuthInfo: "envtest"}
	kc.CurrentContext = "envtest"
	path := t.TempDir() + "/kubeconfig"
	if err := clientcmd.WriteToFile(*kc, path); err != nil {
		t.Fatal(err)
	}
	return path
}
