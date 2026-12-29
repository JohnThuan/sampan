package scheduler

import "github.com/JohnThuan/sampan/internal/state"

// Place picks a node for one task of job, or "" if none has room.
//
// Among nodes with room, in order: keep non-GPU jobs off GPU nodes, avoid
// nodes that already run this job, then take the fullest node (or the
// emptiest, with spread).
func Place(job state.Job, nodes []state.Node, tasks []state.Task, jobs map[string]state.Job, spread bool) string {
	type usage struct{ cpu, mem, gpu, same int }
	used := map[string]usage{}
	for _, t := range tasks {
		u, j := used[t.Node], jobs[t.Job]
		u.cpu += j.CPU
		u.mem += j.MemMB
		u.gpu += j.GPU
		if t.Job == job.Name && t.Version == job.Version && t.State != state.Stopping {
			u.same++
		}
		used[t.Node] = u
	}

	best := ""
	var bestScore [3]float64
	for _, n := range nodes {
		u := used[n.Name]
		cpu := n.CPU - u.cpu - job.CPU
		mem := n.MemMB - u.mem - job.MemMB
		if cpu < 0 || mem < 0 || n.GPU-u.gpu < job.GPU {
			continue
		}

		var score [3]float64
		if job.GPU == 0 && n.GPU > 0 {
			score[0] = 1
		}
		score[1] = float64(u.same)
		score[2] = float64(cpu)/float64(max(n.CPU, 1)) + float64(mem)/float64(max(n.MemMB, 1))
		if spread {
			score[2] = -score[2]
		}
		if best == "" || less(score, bestScore) {
			best, bestScore = n.Name, score
		}
	}
	return best
}

func less(a, b [3]float64) bool {
	for i := range a {
		if a[i] != b[i] {
			return a[i] < b[i]
		}
	}
	return false
}
