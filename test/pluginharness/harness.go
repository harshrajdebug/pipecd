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

// Package pluginharness runs a pipedv1 plugin binary the way piped runs it and
// drives it through its gRPC API, with an in-memory piped side.
//
// This is a prototype: it covers the DeploymentService and the parts of the
// piped PluginService that stage plugins use (logs, metadata, stage commands).
package pluginharness

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/pipe-cd/pipecd/pkg/model"
	"github.com/pipe-cd/pipecd/pkg/plugin/api/v1alpha1/common"
	"github.com/pipe-cd/pipecd/pkg/plugin/api/v1alpha1/deployment"
	"github.com/pipe-cd/pipecd/pkg/plugin/api/v1alpha1/livestate"
	"github.com/pipe-cd/pipecd/pkg/plugin/api/v1alpha1/planpreview"
	"github.com/pipe-cd/pipecd/pkg/plugin/pipedservice"
)

// BuildPlugin builds the plugin module in dir and returns the binary path.
func BuildPlugin(t *testing.T, dir string) string {
	t.Helper()
	out := filepath.Join(t.TempDir(), filepath.Base(dir))
	cmd := exec.Command("go", "build", "-o", out, ".")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("building plugin in %s: %v\n%s", dir, err, b)
	}
	return out
}

// FakePiped is an in-memory implementation of the piped side of the plugin API.
type FakePiped struct {
	pipedservice.UnimplementedPluginServiceServer

	mu             sync.Mutex
	logs           map[string][]string // deploymentID/stageID -> log lines
	stageMetadata  map[string]string   // deploymentID/stageID/key -> value
	pluginMetadata map[string]string   // deploymentID/plugin/key -> value
	sharedMetadata map[string]string   // deploymentID/key -> value
	commands       map[string][]*model.Command
}

func newFakePiped() *FakePiped {
	return &FakePiped{
		logs:           map[string][]string{},
		stageMetadata:  map[string]string{},
		pluginMetadata: map[string]string{},
		sharedMetadata: map[string]string{},
		commands:       map[string][]*model.Command{},
	}
}

func key(parts ...string) string { return strings.Join(parts, "/") }

// Logs returns the log lines the plugin reported for a stage.
func (f *FakePiped) Logs(deploymentID, stageID string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.logs[key(deploymentID, stageID)]...)
}

// AddStageCommand queues a command (for example APPROVE_STAGE) for a stage.
func (f *FakePiped) AddStageCommand(deploymentID, stageID string, c *model.Command) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.commands[key(deploymentID, stageID)] = append(f.commands[key(deploymentID, stageID)], c)
}

// SetSharedMetadata sets deployment metadata that piped shares with every plugin.
func (f *FakePiped) SetSharedMetadata(deploymentID, k, v string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sharedMetadata[key(deploymentID, k)] = v
}

func (f *FakePiped) appendLogs(dID, sID string, blocks []*model.LogBlock) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, b := range blocks {
		f.logs[key(dID, sID)] = append(f.logs[key(dID, sID)], b.Log)
	}
}

// InstallTool serves a tool from the local PATH, ignoring the requested version.
// A missing tool is reported as an error, as when piped fails to download it.
func (f *FakePiped) InstallTool(_ context.Context, req *pipedservice.InstallToolRequest) (*pipedservice.InstallToolResponse, error) {
	path, err := exec.LookPath(req.Name)
	if err != nil {
		return nil, fmt.Errorf("harness: tool %s %s is not on PATH: %w", req.Name, req.Version, err)
	}
	return &pipedservice.InstallToolResponse{InstalledPath: path}, nil
}

func (f *FakePiped) ReportStageLogs(_ context.Context, req *pipedservice.ReportStageLogsRequest) (*pipedservice.ReportStageLogsResponse, error) {
	f.appendLogs(req.DeploymentId, req.StageId, req.Blocks)
	return &pipedservice.ReportStageLogsResponse{}, nil
}

func (f *FakePiped) ReportStageLogsFromLastCheckpoint(_ context.Context, req *pipedservice.ReportStageLogsFromLastCheckpointRequest) (*pipedservice.ReportStageLogsFromLastCheckpointResponse, error) {
	f.appendLogs(req.DeploymentId, req.StageId, req.Blocks)
	return &pipedservice.ReportStageLogsFromLastCheckpointResponse{}, nil
}

func (f *FakePiped) GetStageMetadata(_ context.Context, req *pipedservice.GetStageMetadataRequest) (*pipedservice.GetStageMetadataResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.stageMetadata[key(req.DeploymentId, req.StageId, req.Key)]
	return &pipedservice.GetStageMetadataResponse{Value: v, Found: ok}, nil
}

func (f *FakePiped) PutStageMetadata(_ context.Context, req *pipedservice.PutStageMetadataRequest) (*pipedservice.PutStageMetadataResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stageMetadata[key(req.DeploymentId, req.StageId, req.Key)] = req.Value
	return &pipedservice.PutStageMetadataResponse{}, nil
}

func (f *FakePiped) PutStageMetadataMulti(_ context.Context, req *pipedservice.PutStageMetadataMultiRequest) (*pipedservice.PutStageMetadataMultiResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for k, v := range req.Metadata {
		f.stageMetadata[key(req.DeploymentId, req.StageId, k)] = v
	}
	return &pipedservice.PutStageMetadataMultiResponse{}, nil
}

func (f *FakePiped) GetDeploymentPluginMetadata(_ context.Context, req *pipedservice.GetDeploymentPluginMetadataRequest) (*pipedservice.GetDeploymentPluginMetadataResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.pluginMetadata[key(req.DeploymentId, req.PluginName, req.Key)]
	return &pipedservice.GetDeploymentPluginMetadataResponse{Value: v, Found: ok}, nil
}

func (f *FakePiped) PutDeploymentPluginMetadata(_ context.Context, req *pipedservice.PutDeploymentPluginMetadataRequest) (*pipedservice.PutDeploymentPluginMetadataResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pluginMetadata[key(req.DeploymentId, req.PluginName, req.Key)] = req.Value
	return &pipedservice.PutDeploymentPluginMetadataResponse{}, nil
}

func (f *FakePiped) PutDeploymentPluginMetadataMulti(_ context.Context, req *pipedservice.PutDeploymentPluginMetadataMultiRequest) (*pipedservice.PutDeploymentPluginMetadataMultiResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for k, v := range req.Metadata {
		f.pluginMetadata[key(req.DeploymentId, req.PluginName, k)] = v
	}
	return &pipedservice.PutDeploymentPluginMetadataMultiResponse{}, nil
}

func (f *FakePiped) GetDeploymentSharedMetadata(_ context.Context, req *pipedservice.GetDeploymentSharedMetadataRequest) (*pipedservice.GetDeploymentSharedMetadataResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.sharedMetadata[key(req.DeploymentId, req.Key)]
	return &pipedservice.GetDeploymentSharedMetadataResponse{Value: v, Found: ok}, nil
}

func (f *FakePiped) ListStageCommands(_ context.Context, req *pipedservice.ListStageCommandsRequest) (*pipedservice.ListStageCommandsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return &pipedservice.ListStageCommandsResponse{Commands: f.commands[key(req.DeploymentId, req.StageId)]}, nil
}

// Plugin is a running plugin process with clients for its services.
type Plugin struct {
	Deployment  deployment.DeploymentServiceClient
	Livestate   livestate.LivestateServiceClient
	PlanPreview planpreview.PlanPreviewServiceClient

	cmd    *exec.Cmd
	conn   *grpc.ClientConn
	done   chan struct{}
	output *syncBuffer
}

// Exited reports whether the plugin process has ended.
func (p *Plugin) Exited() bool {
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

// Output returns what the plugin process wrote to stdout and stderr.
func (p *Plugin) Output() string { return p.output.String() }

type syncBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// IsolatedEnv returns an environment that keeps a plugin away from the
// developer's real clusters and cloud accounts.
func IsolatedEnv(t *testing.T) []string {
	home := t.TempDir()
	return []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + home,
		"KUBECONFIG=" + filepath.Join(home, "no-kubeconfig"),
		"AWS_ACCESS_KEY_ID=harness", "AWS_SECRET_ACCESS_KEY=harness", "AWS_REGION=us-east-1",
		"AWS_EC2_METADATA_DISABLED=true", "AWS_CONFIG_FILE=" + filepath.Join(home, "none"), "AWS_SHARED_CREDENTIALS_FILE=" + filepath.Join(home, "none"),
		"GOOGLE_APPLICATION_CREDENTIALS=" + filepath.Join(home, "none"), "CLOUDSDK_CONFIG=" + home,
	}
}

// Stop kills the plugin process, as when piped stops.
func (p *Plugin) Stop() {
	p.conn.Close()
	if p.cmd.Process != nil {
		_ = p.cmd.Process.Kill()
	}
	<-p.done
}

// Harness owns the fake piped side and the plugins started against it.
type Harness struct {
	Piped *FakePiped

	t       *testing.T
	address string
}

// New starts the fake piped PluginService.
func New(t *testing.T) *Harness {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	fp := newFakePiped()
	s := grpc.NewServer()
	pipedservice.RegisterPluginServiceServer(s, fp)
	go func() { _ = s.Serve(lis) }()
	t.Cleanup(s.Stop)
	return &Harness{Piped: fp, t: t, address: lis.Addr().String()}
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// PluginConfig is the per-plugin entry of the piped configuration, passed to the
// plugin with --config exactly as piped passes it.
type PluginConfig struct {
	Name          string            `json:"name"`
	URL           string            `json:"url"`
	Port          int               `json:"port"`
	Config        json.RawMessage   `json:"config,omitempty"`
	DeployTargets []json.RawMessage `json:"deployTargets,omitempty"`
}

// Start runs the plugin binary with the arguments piped uses and waits until its
// DeploymentService answers.
func (h *Harness) Start(bin string, cfg PluginConfig) *Plugin {
	h.t.Helper()
	p, err := h.TryStart(bin, cfg)
	if err != nil {
		h.t.Fatal(err)
	}
	return p
}

// TryStart is Start that returns an error when the plugin does not come up.
func (h *Harness) TryStart(bin string, cfg PluginConfig) (*Plugin, error) {
	h.t.Helper()
	cfg.Port = freePort(h.t)
	if cfg.URL == "" {
		cfg.URL = "file://" + bin
	}
	b, err := json.Marshal(cfg)
	if err != nil {
		h.t.Fatal(err)
	}
	cmd := exec.Command(bin, "start", "--piped-plugin-service", h.address, "--config", string(b))
	out := &syncBuffer{}
	cmd.Stdout, cmd.Stderr = out, out
	cmd.Env = IsolatedEnv(h.t)
	if err := cmd.Start(); err != nil {
		h.t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { _ = cmd.Wait(); close(done) }()

	conn, err := grpc.NewClient(fmt.Sprintf("127.0.0.1:%d", cfg.Port), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		h.t.Fatal(err)
	}
	p := &Plugin{
		Deployment:  deployment.NewDeploymentServiceClient(conn),
		Livestate:   livestate.NewLivestateServiceClient(conn),
		PlanPreview: planpreview.NewPlanPreviewServiceClient(conn),
		cmd:         cmd, conn: conn, done: done, output: out,
	}
	h.t.Cleanup(func() {
		select {
		case <-done:
		default:
			p.Stop()
		}
	})

	deadline := time.Now().Add(30 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, err := p.Deployment.FetchDefinedStages(ctx, &deployment.FetchDefinedStagesRequest{})
		cancel()
		if err == nil {
			return p, nil
		}
		select {
		case <-done:
			return nil, fmt.Errorf("plugin %s exited before it was ready: %v\n%s", cfg.Name, err, out.String())
		default:
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("plugin %s not ready: %v", cfg.Name, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// NewDeployment returns a deployment that passes the plugin API validation.
func NewDeployment(id string) *model.Deployment {
	now := time.Now().Unix()
	return &model.Deployment{
		Id:              id,
		ApplicationId:   "app-1",
		ApplicationName: "app-1",
		PipedId:         "piped-1",
		ProjectId:       "project-1",
		GitPath: &model.ApplicationGitPath{
			Repo: &model.ApplicationGitRepository{Id: "repo-1", Remote: "https://example.com/repo.git", Branch: "main"},
			Path: "apps/app-1",
		},
		Trigger: &model.DeploymentTrigger{
			Commit:    &model.Commit{Hash: "0123abc", Message: "test", Author: "test", Branch: "main", CreatedAt: now},
			Timestamp: now,
		},
		Status:    model.DeploymentStatus_DEPLOYMENT_RUNNING,
		CreatedAt: now,
		UpdatedAt: now,
	}
}

// NewStage returns a pipeline stage that passes the plugin API validation.
func NewStage(id, name string) *model.PipelineStage {
	now := time.Now().Unix()
	return &model.PipelineStage{Id: id, Name: name, Status: model.StageStatus_STAGE_RUNNING, CreatedAt: now, UpdatedAt: now}
}

// NewSource returns a deployment source whose application config is appConfig,
// the content of an app.pipecd.yaml file.
func NewSource(dir, appConfig string) *common.DeploymentSource {
	return &common.DeploymentSource{
		ApplicationDirectory:      dir,
		CommitHash:                "0123abc",
		ApplicationConfig:         []byte(appConfig),
		ApplicationConfigFilename: "app.pipecd.yaml",
	}
}
