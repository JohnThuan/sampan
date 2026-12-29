package main

import (
	"bytes"
	"flag"
	"fmt"
	"log"
	"os"
	"os/exec"
	goruntime "runtime"
	"time"

	"github.com/JohnThuan/sampan/internal/agent"
	"github.com/JohnThuan/sampan/internal/api"
	"github.com/JohnThuan/sampan/internal/runtime"
)

func main() {
	node := flag.String("node", "", "node name (required)")
	ip := flag.String("ip", "127.0.0.1", "this node's IP, as the load balancer sees it")
	server := flag.String("server", "http://127.0.0.1:7070", "control plane URL, or several separated by commas")
	fake := flag.Bool("fake", false, "pretend to run containers")
	socket := flag.String("docker", "/var/run/docker.sock", "Docker socket")
	cpu := flag.Int("cpu", goruntime.NumCPU()*1000, "CPU to offer, 1000 = one core")
	mem := flag.Int("mem", totalMemMB(), "memory to offer, in MB")
	gpu := flag.Int("gpu", countGPUs(), "GPUs to offer")
	drain := flag.Duration("drain", 5*time.Second, "how long a task keeps serving before it stops")
	flag.Parse()
	if *node == "" {
		log.Fatal("-node is required")
	}

	var rt runtime.Runtime = runtime.NewDocker(*node, *ip, *socket)
	if *fake {
		rt = runtime.NewFake()
	}

	a := &agent.Agent{
		Node: *node, CPU: *cpu, MemMB: *mem, GPU: *gpu,
		Client:    &api.Client{URLs: *server, Token: os.Getenv("SAMPAN_TOKEN")},
		Runtime:   rt,
		DrainTime: *drain,
	}
	log.Printf("agent %s using %s, cpu %d, mem %d MB, gpu %d", *node, *server, *cpu, *mem, *gpu)

	beat := func() {
		if err := a.Beat(); err != nil {
			log.Printf("heartbeat: %v", err)
		}
	}
	beat()

	// On its own ticker, since a heartbeat can hang on a bad network.
	go func() {
		for range time.Tick(500 * time.Millisecond) {
			if err := a.CheckLease(); err != nil {
				log.Printf("lease: %v", err)
			}
		}
	}()
	for range time.Tick(time.Second) {
		beat()
	}
}

func totalMemMB() int {
	var kb int
	data, _ := os.ReadFile("/proc/meminfo")
	fmt.Sscanf(string(data), "MemTotal: %d kB", &kb)
	return kb / 1024
}

func countGPUs() int {
	out, err := exec.Command("nvidia-smi", "-L").Output()
	if err != nil {
		return 0
	}
	return bytes.Count(out, []byte("(UUID: GPU-"))
}
