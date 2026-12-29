package api

import "github.com/JohnThuan/sampan/internal/runtime"

type RunningTask struct {
	ID   string `json:"id"`
	Addr string `json:"addr"`
	// Ready turns true once the task has passed a health check.
	Ready bool `json:"ready"`
}

type HeartbeatRequest struct {
	Node string `json:"node"`
	// Boot is new each time the agent starts, and Seq counts up from there.
	Boot    string        `json:"boot"`
	Seq     int           `json:"seq"`
	CPU     int           `json:"cpu"`
	MemMB   int           `json:"mem_mb"`
	GPU     int           `json:"gpu"`
	Running []RunningTask `json:"running"`
	// Present also covers containers that have exited, or are still being
	// started or stopped.
	Present []string `json:"present"`
}

type HeartbeatResponse struct {
	Tasks []runtime.Spec `json:"tasks"`
}

type Service struct {
	Health string   `json:"health"`
	Addrs  []string `json:"addrs"`
}

type NodeStatus struct {
	Name     string `json:"name"`
	Alive    bool   `json:"alive"`
	Draining bool   `json:"draining"`
	CPU      int    `json:"cpu"`
	CPUUsed  int    `json:"cpu_used"`
	Mem      int    `json:"mem"`
	MemUsed  int    `json:"mem_used"`
	GPU      int    `json:"gpu"`
	GPUUsed  int    `json:"gpu_used"`
}

type TaskStatus struct {
	ID    string `json:"id"`
	Job   string `json:"job"`
	Node  string `json:"node"`
	State string `json:"state"`
	Addr  string `json:"addr"`
}

type ControlPlane struct {
	ID     int    `json:"id"`
	URL    string `json:"url"`
	Leader bool   `json:"leader"`
}

type Status struct {
	Control []ControlPlane `json:"control"`
	Nodes   []NodeStatus   `json:"nodes"`
	Tasks   []TaskStatus   `json:"tasks"`
	// Volumes maps each volume to its node.
	Volumes map[string]string `json:"volumes"`
}
