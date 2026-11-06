/* Derived from krun-dev/database-benchmarks e8adb5cf72b6572fc39a5a65a60697358e083147 (Apache-2.0; modified for warm scans, round seeds, and isolated setup). */
/* PostgreSQL wire-protocol counterpart of src/app/benchmark.rs.
 * Build: cc -std=c11 -O2 -Wall -Wextra -o neon-performance-client this-file.c -ldl
 * Uses the tested PostgreSQL distribution's libpq at runtime. */
#define _POSIX_C_SOURCE 200809L
#include <dlfcn.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

typedef struct pg_conn PGconn;
typedef struct pg_result PGresult;
#define FN(ret, name, args) static ret (*name) args
FN(PGconn *, PQconnectdb, (const char *));
FN(int, PQstatus, (const PGconn *));
FN(char *, PQerrorMessage, (const PGconn *));
FN(PGresult *, PQexec, (PGconn *, const char *));
FN(int, PQresultStatus, (const PGresult *));
FN(int, PQntuples, (const PGresult *));
FN(char *, PQgetvalue, (const PGresult *, int, int));
FN(void, PQclear, (PGresult *));
FN(void, PQfinish, (PGconn *));
FN(int, PQgetCopyData, (PGconn *, char **, int));
FN(void, PQfreemem, (void *));
FN(PGresult *, PQgetResult, (PGconn *));
static PGconn *db;

static double now(void) {
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts)) abort();
    return ts.tv_sec + ts.tv_nsec / 1e9;
}
static uint64_t next(uint64_t *state) {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    return *state;
}
static void payload_hex(unsigned id, char *out, unsigned count) {
    static const char hex[] = "0123456789abcdef";
    uint64_t state = id ^ UINT64_C(0x5a17927439af8bc1);
    for (unsigned i = 0; i < count; i += 8) {
        uint64_t word = next(&state);
        for (unsigned j = 0; j < 8 && i + j < count; j++) {
            unsigned byte = (word >> (8 * j)) & 255;
            *out++ = hex[byte >> 4];
            *out++ = hex[byte & 15];
        }
    }
    *out = 0;
}
static PGresult *query(const char *sql) {
    PGresult *r = PQexec(db, sql);
    int status = r ? PQresultStatus(r) : -1;
    if (status != 1 && status != 2 && status != 3) {
        fprintf(stderr, "SQL failed: %s\n", PQerrorMessage(db));
        exit(2);
    }
    return r;
}
static void execute(const char *sql) { PQclear(query(sql)); }
static void check(const char *sql, const char *expected) {
    PGresult *r = query(sql);
    if (PQntuples(r) != 1 || strcmp(PQgetvalue(r, 0, 0), expected)) {
        fprintf(stderr, "Result validation failed; expected %s\n", expected);
        exit(3);
    }
    PQclear(r);
}
static int cmp(const void *a, const void *b) {
    double x = *(const double *)a, y = *(const double *)b;
    return (x > y) - (x < y);
}
int main(int argc, char **argv) {
    if (argc < 4) {
        fprintf(stderr, "usage: client CONNINFO ACTION ROWS [SAMPLES] [BATCH]\n");
        return 1;
    }
    void *lib = dlopen("libpq.so.5", RTLD_NOW);
    if (!lib) { fprintf(stderr, "%s\n", dlerror()); return 1; }
#define LOAD(name) do { *(void **)(&name) = dlsym(lib, #name); if (!name) abort(); } while (0)
    LOAD(PQconnectdb); LOAD(PQstatus); LOAD(PQerrorMessage); LOAD(PQexec);
    LOAD(PQresultStatus); LOAD(PQntuples); LOAD(PQgetvalue); LOAD(PQclear);
    LOAD(PQfinish); LOAD(PQgetCopyData); LOAD(PQfreemem); LOAD(PQgetResult);
    double connecting = now();
    db = PQconnectdb(argv[1]);
    double connection_ms = (now() - connecting) * 1000;
    if (PQstatus(db)) { fprintf(stderr, "%s\n", PQerrorMessage(db)); return 2; }
    const char *action = argv[2];
    if (!strcmp(action, "sql")) {
        PGresult *r = query(argv[3]);
        for (int i = 0; i < PQntuples(r); i++) puts(PQgetvalue(r, i, 0));
        PQclear(r); PQfinish(db); return 0;
    }
    if (!strcmp(action, "basebackup")) {
        PGresult *r = query(argv[3]);
        if (PQresultStatus(r) != 3) return 2;
        PQclear(r);
        char *buf; int n;
        while ((n = PQgetCopyData(db, &buf, 0)) > 0) {
            if (fwrite(buf, 1, (size_t)n, stdout) != (size_t)n) return 2;
            PQfreemem(buf);
        }
        if (n != -1) return 2;
        while ((r = PQgetResult(db))) {
            if (PQresultStatus(r) != 1) return 2;
            PQclear(r);
        }
        PQfinish(db); return 0;
    }
    unsigned rows = (unsigned)strtoul(argv[3], NULL, 10);
    unsigned samples = argc > 4 ? (unsigned)strtoul(argv[4], NULL, 10) : 1000;
    unsigned batch = argc > 5 ? (unsigned)strtoul(argv[5], NULL, 10) : 1;
    if (rows < 1024 || !samples || batch > 1000 || !batch) return 1;
    execute("SET jit=off; SET max_parallel_workers_per_gather=0; SET statement_timeout='120s'");
    char *sql = malloc(1024 * 1024);
    if (!sql) return 1;
    if (!strcmp(action, "load")) {
        execute("CREATE TABLE kv(id BIGINT PRIMARY KEY,n BIGINT NOT NULL,payload BYTEA NOT NULL); CREATE INDEX kv_n ON kv(n); ALTER TABLE kv ALTER COLUMN payload SET STORAGE PLAIN");
        double start = now();
        for (unsigned low = 1; low <= rows; low += 100) {
            char *p = sql; p += sprintf(p, "BEGIN; INSERT INTO kv VALUES ");
            for (unsigned id = low; id <= rows && id < low + 100; id++) {
                p += sprintf(p, "%s(%u,%u,decode('", id == low ? "" : ",", id, id);
                payload_hex(id, p, 1024); p += 2048;
                p += sprintf(p, "','hex'))");
            }
            sprintf(p, ";COMMIT;"); execute(sql);
        }
        double elapsed = now() - start;
        char expected[100];
        snprintf(expected, sizeof expected, "%u:%llu", rows,
                 (unsigned long long)rows * (rows + 1) / 2);
        check("SELECT count(*)::text||':'||sum(n)::text FROM kv", expected);
        execute("ANALYZE kv");
        printf("{\"action\":\"load\",\"rows\":%u,\"wall_seconds\":%.9f,\"validation\":true}\n", rows, elapsed);
        PQfinish(db); free(sql); return 0;
    }
    if (!strcmp(action, "hot")) {
        for (unsigned id = 1; id <= 128; id++) {
            sprintf(sql, "SELECT octet_length(payload) FROM kv WHERE id=%u", id); execute(sql);
        }
    }
    if (getenv("BENCH_WARM_SCAN")) execute("SELECT sum(octet_length(payload)) FROM kv");
    int writes = !strcmp(action, "writes");
    if (!writes && strcmp(action, "random") && strcmp(action, "hot") && strcmp(action, "range")) return 1;
    unsigned long long before = 0;
    if (writes) {
        const char *previous = getenv("BENCH_PREVIOUS_UPDATES");
        before = 1024ULL * 1025 / 2 + (previous ? strtoull(previous, NULL, 10) : 0);
    }
    double *durations = calloc(samples, sizeof(double)), *sorted = calloc(samples, sizeof(double));
    if (!durations || !sorted) return 1;
    uint64_t rng = getenv("BENCH_SEED") ? strtoull(getenv("BENCH_SEED"), NULL, 10) : UINT64_C(0xf6371aab6c92041d);
    /* The controller can evict Pageserver layers after this SQL connection is
     * established, so connection startup cannot hide the cold download cost. */
    const char *ready = getenv("NEON_BENCH_READY"), *go = getenv("NEON_BENCH_GO");
    if (ready && go) {
        FILE *flag = fopen(ready, "w");
        if (!flag) return 2;
        fclose(flag);
        double deadline = now() + 120;
        struct timespec pause = {0, 10000000};
        while (access(go, F_OK)) {
            if (now() > deadline) { fprintf(stderr, "Cold-read gate timed out\n"); return 2; }
            nanosleep(&pause, NULL);
        }
    }
    double start = now();
    for (unsigned i = 0; i < samples; i++) {
        uint64_t random = next(&rng);
        char expected[128] = {0};
        if (writes) {
            char *p = sql; p += sprintf(p, "BEGIN;");
            for (unsigned j = 0; j < batch; j++)
                p += sprintf(p, "UPDATE kv SET n=n+1 WHERE id=%u;", 1 + (i * batch + j) % 1024);
            sprintf(p, "COMMIT;");
        } else if (!strcmp(action, "range")) {
            unsigned low = 1 + random % (rows - 1000 + 1);
            sprintf(sql, "SELECT sum(octet_length(payload)) FROM kv WHERE id BETWEEN %u AND %u", low, low + 999);
            strcpy(expected, "1024000");
        } else {
            unsigned id = 1 + random % (!strcmp(action, "hot") ? 128 : rows);
            sprintf(sql, "SELECT octet_length(payload)::text||':'||encode(substring(payload from 1 for 8),'hex') FROM kv WHERE id=%u", id);
            strcpy(expected, "1024:"); payload_hex(id, expected + 5, 8);
        }
        double op = now(); PGresult *r = query(sql);
        durations[i] = (now() - op) * 1000;
        if (!writes && (PQntuples(r) != 1 || strcmp(PQgetvalue(r, 0, 0), expected))) {
            fprintf(stderr, "Sample %u failed validation\n", i); return 3;
        }
        PQclear(r);
    }
    double wall = now() - start;
    if (writes) {
        char expected[100];
        snprintf(expected, sizeof expected, "%llu", before + (unsigned long long)samples * batch);
        check("SELECT sum(n) FROM kv WHERE id<=1024", expected);
    }
    memcpy(sorted, durations, samples * sizeof(double)); qsort(sorted, samples, sizeof(double), cmp);
    printf("{\"action\":\"%s\",\"rows\":%u,\"batch\":%u,\"count\":%u,\"p50_ms\":%.9f,\"p99_ms\":%.9f,\"max_ms\":%.9f,\"wall_seconds\":%.9f,\"wall_ops_per_second\":%.9f,\"connection_ms\":%.9f,\"validation\":true,\"samples_ms\":[",
           action, rows, batch, samples, sorted[(samples + 1) / 2 - 1], sorted[(99 * samples + 99) / 100 - 1], sorted[samples - 1], wall, samples / wall, connection_ms);
    for (unsigned i = 0; i < samples; i++) printf("%s%.9f", i ? "," : "", durations[i]);
    puts("]}"); PQfinish(db); free(sql); free(sorted); free(durations); return 0;
}
