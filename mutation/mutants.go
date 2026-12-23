package main

// mutant is one deliberate bug: a piece of text in one file, replaced by another.
type mutant struct {
	Name string
	File string
	Old  string
	New  string
}

var mutants = []mutant{
	{"vote without the log check", "raft/election.go",
		"granted := free && upToDate", "granted := free; _ = upToDate"},
	{"vote for two candidates in one term", "raft/election.go",
		"free := n.vote == None || n.vote == m.From", "free := true"},
	{"win an election one vote short", "raft/election.go",
		"len(n.votes) > len(n.cfg.Nodes)/2", "len(n.votes) >= len(n.cfg.Nodes)/2"},
	{"do not store the vote", "raft/election.go",
		"n.setHardState(n.term, m.From)", "n.vote = m.From"},
	{"new leader adds no empty entry", "raft/election.go",
		"n.appendAsLeader(nil)\n", "\n"},
	{"new leader keeps old match indexes", "raft/election.go",
		"*p = peer{id: p.id, next:", "*p = peer{id: p.id, match: p.match, next:"},
	{"commit an old-term entry by counting", "raft/replication.go",
		"majority > n.commit && n.log[majority].Term == n.term", "majority > n.commit"},
	{"commit with one copy too few", "raft/replication.go",
		"majority := quorumValue(stored)", "majority := quorumValue(append(stored, n.last().Index, n.last().Index))"},
	{"accept entries without the previous-term check", "raft/replication.go",
		"|| n.log[m.LogIndex].Term != m.LogTerm {", "{"},
	{"follower commits past what the message proved", "raft/replication.go",
		"n.commitTo(min(m.Commit, matched))", "n.commitTo(min(m.Commit, n.last().Index))"},
	{"follower confirms its whole log", "raft/replication.go",
		"OK: true, Match: matched", "OK: true, Match: n.last().Index"},
	{"cut the log on every append", "raft/replication.go",
		"if e.Index <= n.last().Index && n.log[e.Index].Term == e.Term {", "if false {"},
	{"never back up after a rejection", "raft/replication.go",
		"next := max(m.Hint, p.match+1); next < p.next", "next := max(m.Hint, p.match+1); false && next < p.next"},
	{"act on messages from old terms", "raft/node.go",
		"if m.Term < n.term {", "if false {"},
	{"answer reads without asking a majority", "raft/read.go",
		"n.reads[0].round <= confirmed", "n.reads[0].round <= confirmed+1"},
	{"read joins a round that already started", "raft/node.go",
		"round: n.round + 1}", "round: max(n.round, 1)}"},
	{"read before committing in the current term", "raft/read.go",
		"if n.log[n.commit].Term == n.term {", "if true {"},
	{"never sync", "storage/wal.go",
		"if err := w.file.Sync(); err != nil {", "if err := error(nil); err != nil {"},
	{"send before the sync", "replica/replica.go",
		"	if err := r.wal.Sync(); err != nil {",
		"	for _, out := range outputs {\n\t\tfor _, m := range out.Messages {\n\t\t\tr.outside.Send(m)\n\t\t}\n\t}\n	if err := r.wal.Sync(); err != nil {"},
	{"leave a torn frame in the file", "storage/wal.go",
		"file.Truncate(int64(len(contents) - len(rest)))", "file.Truncate(int64(len(contents)))"},
	{"answer a write that another entry replaced", "replica/replica.go",
		"if w.term == e.Term {", "if true {"},
	{"apply a retried command twice", "kv/kv.go",
		"if c.Seq == last.seq {", "if false {"},
}
