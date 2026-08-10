package dagtask

import "context"

type Func func(ctx context.Context) error

type Task struct {
	Key       string
	Run       Func
	DependsOn []string
}

type DAG struct {
	tasks    map[string]Task
	keys     []string
	executed bool
}

func New(tasks ...Task) *DAG {
	m := make(map[string]Task, len(tasks))
	keys := make([]string, 0, len(tasks))
	for _, t := range tasks {
		m[t.Key] = t
		keys = append(keys, t.Key)
	}
	return &DAG{tasks: m, keys: keys}
}

func (d *DAG) Validate() error {
	seen := make(map[string]struct{}, len(d.keys))
	for _, key := range d.keys {
		if key == "" {
			return ErrEmptyKey
		}
		if _, ok := seen[key]; ok {
			return &duplicateKeyError{key: key}
		}
		seen[key] = struct{}{}

		task := d.tasks[key]
		if task.Run == nil {
			return ErrNilRun
		}
		for _, dep := range task.DependsOn {
			if _, ok := d.tasks[dep]; !ok {
				return &unknownDependencyError{task: key, dep: dep}
			}
		}
	}

	visited := make(map[string]int, len(d.keys))
	for _, key := range d.keys {
		if path, ok := detectCycle(d.tasks, key, visited); ok {
			return &cycleError{path: path}
		}
	}
	return nil
}

func detectCycle(tasks map[string]Task, start string, visited map[string]int) ([]string, bool) {
	const (
		visiting = iota + 1
		done
	)

	var dfs func(key string, path []string) ([]string, bool)
	dfs = func(key string, path []string) ([]string, bool) {
		switch visited[key] {
		case visiting:
			for i, k := range path {
				if k == key {
					return append(path[i:], key), true
				}
			}
			return append(path, key), true
		case done:
			return nil, false
		}

		visited[key] = visiting
		path = append(path, key)
		for _, dep := range tasks[key].DependsOn {
			if cyclePath, ok := dfs(dep, path); ok {
				return cyclePath, true
			}
		}
		visited[key] = done
		return nil, false
	}

	return dfs(start, nil)
}
