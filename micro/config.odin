package micro

import "core:strings"
import "core:unicode/utf8"

@(private)
valid_name :: proc(s: string) -> bool {
	if len(s) == 0 || len(s) > 128 { return false }
	for i in 0..<len(s) {
		switch s[i] {
		case 'a'..='z', 'A'..='Z', '0'..='9', '-', '_':
		case: return false
		}
	}
	return true
}

@(private)
valid_version :: proc(s: string) -> bool {
	if len(s) == 0 || len(s) > 128 { return false }
	main, plus, build := strings.partition(s, "+")
	if plus != "" && !valid_version_suffix(build, false) { return false }
	core, dash, pre := strings.partition(main, "-")
	if dash != "" && !valid_version_suffix(pre, true) { return false }
	count, start := 0, 0
	for i in 0..=len(core) {
		if i < len(core) && core[i] != '.' {
			if core[i] < '0' || core[i] > '9' { return false }
			continue
		}
		if i == start || (i - start > 1 && core[start] == '0') { return false }
		count += 1
		start = i + 1
	}
	return count == 3
}

@(private)
valid_version_suffix :: proc(s: string, prerelease: bool) -> bool {
	start := 0
	numeric := true
	for i in 0..=len(s) {
		if i < len(s) && s[i] != '.' {
			switch s[i] {
			case '0'..='9':
			case 'a'..='z', 'A'..='Z', '-': numeric = false
			case: return false
			}
			continue
		}
		if i == start || (prerelease && numeric && i - start > 1 && s[start] == '0') { return false }
		start, numeric = i + 1, true
	}
	return true
}

@(private)
valid_queue :: proc(s: string) -> bool {
	if len(s) > 128 || !utf8.valid_string(s) { return false }
	for i in 0..<len(s) {
		if s[i] <= ' ' || s[i] == 127 || s[i] == '*' || s[i] == '>' { return false }
	}
	return true
}

@(private)
valid_endpoint :: proc(config: Endpoint_Config) -> bool {
	return config.handler != nil && valid_name(config.name) && len(config.subject) <= 512 &&
	       utf8.valid_string(config.subject) && valid_queue(config.queue_group) && valid_metadata(config.metadata)
}

@(private)
valid_metadata :: proc(metadata: map[string]string) -> bool {
	if len(metadata) > 16 { return false }
	remaining := 1024
	for key, value in metadata {
		if len(key) > remaining || len(value) > remaining - len(key) ||
		   !utf8.valid_string(key) || !utf8.valid_string(value) { return false }
		remaining -= len(key) + len(value)
	}
	return true
}

@(private)
clone_metadata :: proc(source: map[string]string) -> (result: map[string]string) {
	if len(source) == 0 { return }
	result = make(map[string]string, len(source))
	for key, value in source { result[strings.clone(key)] = strings.clone(value) }
	return
}

@(private)
free_metadata :: proc(metadata: map[string]string) {
	for key, value in metadata {
		delete(key)
		delete(value)
	}
	delete(metadata)
}
