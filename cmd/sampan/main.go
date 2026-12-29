package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"

	"github.com/JohnThuan/sampan/internal/api"
	"github.com/JohnThuan/sampan/internal/runtime"
	"github.com/JohnThuan/sampan/internal/state"
)

const usage = `usage:
  sampan run <job> --image <image> [flags]   start or update a job
  sampan status                              show nodes and tasks
  sampan drain <node>                        move everything off a node
  sampan undrain <node>                      let it take work again
  sampan volume free <name>                  give up on a volume whose node is gone for good
  sampan secret set <name>                   save a secret, read from standard input
  sampan secret list
  sampan secret drop <name>
  sampan login <registry> <user>             save a registry login, password from standard input
  sampan control add <id> <url>              add a control plane started with -join
  sampan control remove <id>                 remove one, then stop it

run flags:
  --replicas N     copies to keep running (default 1, 0 stops the job)
  --port N         port the container listens on
  --health PATH    HTTP path to health check (default: TCP check)
  --cpu N          cores each copy needs, like 0.5
  --mem N          memory each copy needs, in MB
  --gpu N          GPUs each copy needs
  --singleton      never run two copies at once
  --env K=V        environment variable, can be repeated
  --volume N:/PATH keep /PATH on the node's disk as volume N, needs --singleton
  --secret K=NAME  environment variable from a secret, can be repeated

A run replaces the whole job, so pass every flag each time.
SAMPAN_SERVER is the control plane URL, or several separated by commas
(default http://127.0.0.1:7070).
SAMPAN_TOKEN is the shared token, if the control plane uses one.`

type list []string

func (l *list) String() string     { return strings.Join(*l, ",") }
func (l *list) Set(v string) error { *l = append(*l, v); return nil }

func main() {
	url := os.Getenv("SAMPAN_SERVER")
	if url == "" {
		url = "http://127.0.0.1:7070"
	}
	client := &api.Client{URLs: url, Token: os.Getenv("SAMPAN_TOKEN")}

	cmd, arg := "", ""
	if len(os.Args) > 1 {
		cmd = os.Args[1]
	}
	if len(os.Args) > 2 {
		arg = os.Args[2]
	}

	var err error
	switch {
	case cmd == "run" && arg != "":
		err = run(client, arg, os.Args[3:])
	case cmd == "status":
		err = status(client)
	case cmd == "drain" && arg != "":
		err = client.Drain(arg)
	case cmd == "undrain" && arg != "":
		err = client.Undrain(arg)
	case cmd == "control" && arg == "add" && len(os.Args) == 5:
		err = client.AddControl(number(os.Args[3]), os.Args[4])
	case cmd == "control" && arg == "remove" && len(os.Args) == 4:
		err = client.RemoveControl(number(os.Args[3]))
	case cmd == "volume" && arg == "free" && len(os.Args) == 4:
		err = client.FreeVolume(os.Args[3])
	case cmd == "secret" && arg == "set" && len(os.Args) == 4:
		err = client.SetSecret(os.Args[3], readSecret())
	case cmd == "secret" && arg == "drop" && len(os.Args) == 4:
		err = client.DropSecret(os.Args[3])
	case cmd == "secret" && arg == "list":
		var names []string
		names, err = client.Secrets()
		for _, n := range names {
			fmt.Println(n)
		}
	case cmd == "login" && len(os.Args) == 4:
		err = client.Login(arg, runtime.Login{Username: os.Args[3], Password: readSecret()})
	default:
		fmt.Println(usage)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// readSecret reads from standard input, so secrets don't end up in the shell
// history or the process list.
func readSecret() string {
	raw, err := io.ReadAll(os.Stdin)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	return strings.TrimRight(string(raw), "\r\n")
}

func number(s string) int {
	n, err := strconv.Atoi(s)
	if err != nil {
		fmt.Fprintf(os.Stderr, "%q is not a number\n", s)
		os.Exit(2)
	}
	return n
}

func run(client *api.Client, name string, args []string) error {
	job := state.Job{Name: name}
	var cpu float64
	var env, secrets, volumes list
	flags := flag.NewFlagSet("run", flag.ExitOnError)
	flags.StringVar(&job.Image, "image", "", "")
	flags.IntVar(&job.Replicas, "replicas", 1, "")
	flags.IntVar(&job.Port, "port", 0, "")
	flags.StringVar(&job.Health, "health", "", "")
	flags.Float64Var(&cpu, "cpu", 0, "")
	flags.IntVar(&job.MemMB, "mem", 0, "")
	flags.IntVar(&job.GPU, "gpu", 0, "")
	flags.BoolVar(&job.Singleton, "singleton", false, "")
	flags.Var(&env, "env", "")
	flags.Var(&secrets, "secret", "")
	flags.Var(&volumes, "volume", "")
	flags.Usage = func() { fmt.Println(usage) }
	flags.Parse(args)
	job.CPU, job.Env, job.Secrets, job.Volumes = int(cpu*1000), env, secrets, volumes
	return client.SubmitJob(job)
}

func status(client *api.Client) error {
	st, err := client.Status()
	if err != nil {
		return err
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "CONTROL\tURL\tROLE")
	for _, c := range st.Control {
		role := "follower"
		if c.Leader {
			role = "leader"
		}
		fmt.Fprintf(w, "%d\t%s\t%s\n", c.ID, c.URL, role)
	}
	fmt.Fprintln(w, "\nNODE\tSTATE\tCPU\tMEM\tGPU")
	for _, n := range st.Nodes {
		s := "alive"
		if n.Draining {
			s = "draining"
		}
		if !n.Alive {
			s = "dead"
		}
		fmt.Fprintf(w, "%s\t%s\t%d/%d\t%d/%d\t%d/%d\n", n.Name, s, n.CPUUsed, n.CPU, n.MemUsed, n.Mem, n.GPUUsed, n.GPU)
	}
	fmt.Fprintln(w, "\nTASK\tJOB\tNODE\tSTATE\tADDR")
	for _, t := range st.Tasks {
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\n", t.ID, t.Job, t.Node, t.State, t.Addr)
	}
	if len(st.Volumes) > 0 {
		fmt.Fprintln(w, "\nVOLUME\tNODE")
		for name, node := range st.Volumes {
			fmt.Fprintf(w, "%s\t%s\n", name, node)
		}
	}
	return w.Flush()
}
