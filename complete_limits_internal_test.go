package catbird

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

// A handler that fans out more jobs than cb_jobs.dependencies, a SMALLINT, can
// hold used to reach the database: the completion's cast raised "smallint out
// of range" and wrote nothing, so the worker ran the handler again until the
// job failed (#62). Complete now refuses the buffer and names the limit.
func TestCompleteRefusesABufferTooLargeForTheSmallint(t *testing.T) {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, "postgres://postgres:postgres@127.0.0.1:5432/cb_tst?sslmode=disable")
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(pool.Close)
	if err := MigrateUp(ctx, pool); err != nil && !strings.Contains(err.Error(), "already") {
		t.Fatalf("migrate: %v", err)
	}

	job := &Job{err: nil}
	for range 32768 {
		job.newJobs = append(job.newJobs, newJob{jobType: "record", queue: "q"})
	}
	job.newJobs = append(job.newJobs, newJob{jobType: "join", queue: "q", dependent: true})

	err = Complete(ctx, pool, job)
	if err == nil {
		t.Fatal("Complete accepted 32768 jobs plus an EnqueueAfter job, which the smallint cannot hold")
	}
	if !strings.Contains(err.Error(), "32767") {
		t.Fatalf("error does not name the limit: %v", err)
	}
	if !strings.Contains(err.Error(), "EnqueueAfter") {
		t.Fatalf("error does not say which call hit the limit: %v", err)
	}
	if job.completed {
		t.Fatal("the job was marked completed although nothing was written")
	}
}
