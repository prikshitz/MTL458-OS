/* Reference implementation of the MTL458 shell, written only to validate
 * the accompanying test harness (run_tests.py). Not a submission template.
 */
#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/wait.h>
#include <fcntl.h>
#include <limits.h>

#define MAX_HIST 2048
#define MAX_ARGS 100
#define MAX_LINE 2048

static char *history[MAX_HIST];
static int hist_count = 0;
static char prev_dir[PATH_MAX] = "";
static char home_dir[PATH_MAX] = "";

typedef enum { TOK_WORD, TOK_PIPE, TOK_IN, TOK_OUT, TOK_APPEND, TOK_SEQ, TOK_AND, TOK_OR } TokType;

typedef struct { TokType type; char *text; } Token;

static Token toks[512];
static int ntoks = 0;

static void add_tok(TokType t, const char *s, int len) {
    toks[ntoks].type = t;
    if (s) {
        toks[ntoks].text = malloc(len + 1);
        memcpy(toks[ntoks].text, s, len);
        toks[ntoks].text[len] = 0;
    } else {
        toks[ntoks].text = NULL;
    }
    ntoks++;
}

static void tokenize(const char *line) {
    ntoks = 0;
    const char *p = line;
    while (*p) {
        if (*p == ' ' || *p == '\t') { p++; continue; }
        if (*p == ';') { add_tok(TOK_SEQ, NULL, 0); p++; continue; }
        if (*p == '&' && *(p + 1) == '&') { add_tok(TOK_AND, NULL, 0); p += 2; continue; }
        if (*p == '|' && *(p + 1) == '|') { add_tok(TOK_OR, NULL, 0); p += 2; continue; }
        if (*p == '|') { add_tok(TOK_PIPE, NULL, 0); p++; continue; }
        if (*p == '>' && *(p + 1) == '>') { add_tok(TOK_APPEND, NULL, 0); p += 2; continue; }
        if (*p == '>') { add_tok(TOK_OUT, NULL, 0); p++; continue; }
        if (*p == '<') { add_tok(TOK_IN, NULL, 0); p++; continue; }
        const char *start = p;
        while (*p && *p != ' ' && *p != '\t' && *p != '|' && *p != '&' &&
               *p != ';' && *p != '<' && *p != '>') p++;
        add_tok(TOK_WORD, start, (int)(p - start));
    }
}

typedef struct {
    char *argv[MAX_ARGS + 1];
    int argc;
    char *infile, *outfile;
    int append;
} SimpleCmd;

typedef struct {
    SimpleCmd cmds[3];
    int ncmds;
} Pipeline;

/* Parse tokens [start, end) (end exclusive, stops before a connector) into a Pipeline. */
static int parse_pipeline(int start, int end, Pipeline *pl) {
    pl->ncmds = 0;
    int i = start;
    memset(&pl->cmds[0], 0, sizeof(SimpleCmd));
    while (i < end) {
        if (toks[i].type == TOK_PIPE) {
            pl->ncmds++;
            memset(&pl->cmds[pl->ncmds], 0, sizeof(SimpleCmd));
            i++;
        } else if (toks[i].type == TOK_IN) {
            i++;
            if (i >= end || toks[i].type != TOK_WORD) return -1;
            pl->cmds[pl->ncmds].infile = toks[i].text;
            i++;
        } else if (toks[i].type == TOK_OUT) {
            i++;
            if (i >= end || toks[i].type != TOK_WORD) return -1;
            pl->cmds[pl->ncmds].outfile = toks[i].text;
            pl->cmds[pl->ncmds].append = 0;
            i++;
        } else if (toks[i].type == TOK_APPEND) {
            i++;
            if (i >= end || toks[i].type != TOK_WORD) return -1;
            pl->cmds[pl->ncmds].outfile = toks[i].text;
            pl->cmds[pl->ncmds].append = 1;
            i++;
        } else if (toks[i].type == TOK_WORD) {
            SimpleCmd *c = &pl->cmds[pl->ncmds];
            if (c->argc < MAX_ARGS) c->argv[c->argc++] = toks[i].text;
            i++;
        } else {
            return -1;
        }
    }
    pl->ncmds++;
    for (int k = 0; k < pl->ncmds; k++) pl->cmds[k].argv[pl->cmds[k].argc] = NULL;
    return 0;
}

static void resolve_home(void) {
    /* The assignment defines "home directory" as the directory the shell
     * was started in (the assumed working directory), not $HOME. */
    if (!getcwd(home_dir, PATH_MAX)) { home_dir[0] = 0; }
}

static int builtin_cd(SimpleCmd *c) {
    char cwd[PATH_MAX];
    if (c->argc > 2) { fprintf(stderr, "Invalid Command\n"); return 1; }
    const char *target = NULL;
    if (c->argc == 1) target = home_dir;
    else if (strcmp(c->argv[1], "~") == 0) target = home_dir;
    else if (strcmp(c->argv[1], "-") == 0) {
        if (prev_dir[0] == 0) { fprintf(stderr, "Invalid Command\n"); return 1; }
        target = prev_dir;
    } else target = c->argv[1];

    if (!getcwd(cwd, PATH_MAX)) { fprintf(stderr, "Invalid Command\n"); return 1; }

    int is_dash = (c->argc == 2 && strcmp(c->argv[1], "-") == 0);
    char saved[PATH_MAX];
    strncpy(saved, cwd, PATH_MAX);

    if (chdir(target) != 0) { fprintf(stderr, "Invalid Command\n"); return 1; }

    strncpy(prev_dir, saved, PATH_MAX);
    if (is_dash) {
        char newcwd[PATH_MAX];
        getcwd(newcwd, PATH_MAX);
        printf("%s\n", newcwd);
    }
    return 0;
}

static void print_history(int n) {
    int start = 0;
    if (n >= 0 && n < hist_count) start = hist_count - n;
    for (int i = start; i < hist_count; i++) printf("%s\n", history[i]);
}

static int run_pipeline(Pipeline *pl) {
    int n = pl->ncmds;
    int pipes[2][2];
    for (int i = 0; i < n - 1; i++) pipe(pipes[i]);

    pid_t pids[3];
    int last_status = 0;
    int any_invalid = 0;

    for (int i = 0; i < n; i++) {
        SimpleCmd *c = &pl->cmds[i];
        pid_t pid = fork();
        if (pid == 0) {
            if (i > 0) { dup2(pipes[i - 1][0], STDIN_FILENO); }
            if (i < n - 1) { dup2(pipes[i][1], STDOUT_FILENO); }
            for (int k = 0; k < n - 1; k++) { close(pipes[k][0]); close(pipes[k][1]); }

            if (c->infile) {
                int fd = open(c->infile, O_RDONLY);
                if (fd < 0) { fprintf(stderr, "Invalid Command\n"); _exit(1); }
                dup2(fd, STDIN_FILENO); close(fd);
            }
            if (c->outfile) {
                int flags = O_WRONLY | O_CREAT | (c->append ? O_APPEND : O_TRUNC);
                int fd = open(c->outfile, flags, 0644);
                if (fd < 0) { fprintf(stderr, "Invalid Command\n"); _exit(1); }
                dup2(fd, STDOUT_FILENO); close(fd);
            }
            if (c->argc == 0) _exit(0);
            execvp(c->argv[0], c->argv);
            /* exec failed: this must be visible even though this child's
             * stdout may be feeding a pipe or a redirected file, so it
             * goes to stderr rather than stdout. */
            fprintf(stderr, "Invalid Command\n");
            fflush(stderr);
            _exit(127);
        } else if (pid > 0) {
            pids[i] = pid;
        } else {
            fprintf(stderr, "Invalid Command\n");
            pids[i] = -1;
        }
    }
    for (int k = 0; k < n - 1; k++) { close(pipes[k][0]); close(pipes[k][1]); }
    for (int i = 0; i < n; i++) {
        if (pids[i] <= 0) { any_invalid = 1; continue; }
        int status;
        waitpid(pids[i], &status, 0);
        if (i == n - 1) {
            if (WIFEXITED(status)) last_status = WEXITSTATUS(status);
            else last_status = 1;
        }
        if (WIFEXITED(status) && WEXITSTATUS(status) == 127) any_invalid = 1;
    }
    if (any_invalid && n == 1) return 1; /* signal not-found for && / || */
    return last_status;
}

int main(void) {
    resolve_home();
    char line[MAX_LINE + 64];

    while (1) {
        printf("MTL458 > ");
        fflush(stdout);
        if (!fgets(line, sizeof(line), stdin)) { break; }
        size_t len = strlen(line);
        if (len && line[len - 1] == '\n') line[len - 1] = 0;

        /* check blank */
        int blank = 1;
        for (char *q = line; *q; q++) if (*q != ' ' && *q != '\t') { blank = 0; break; }
        if (blank) continue;

        if (hist_count < MAX_HIST) history[hist_count++] = strdup(line);

        tokenize(line);
        if (ntoks == 0) continue;

        /* single builtin fast paths: exit / history, only valid as the
         * whole line per assignment (never appear mid pipeline). */
        if (ntoks >= 1 && toks[0].type == TOK_WORD && strcmp(toks[0].text, "exit") == 0 && ntoks == 1) {
            break;
        }

        /* split top-level by SEQ/AND/OR */
        int seg_start = 0;
        int prev_status = 0;
        int have_prev = 0;
        TokType pending_connector = TOK_SEQ;
        for (int i = 0; i <= ntoks; i++) {
            if (i == ntoks || toks[i].type == TOK_SEQ || toks[i].type == TOK_AND || toks[i].type == TOK_OR) {
                int run_it = 1;
                if (have_prev) {
                    if (pending_connector == TOK_AND) run_it = (prev_status == 0);
                    else if (pending_connector == TOK_OR) run_it = (prev_status != 0);
                }
                if (seg_start < i) {
                    if (run_it) {
                        /* builtins that must be whole-segment */
                        if (toks[seg_start].type == TOK_WORD && strcmp(toks[seg_start].text, "cd") == 0) {
                            SimpleCmd c; memset(&c, 0, sizeof(c));
                            for (int k = seg_start; k < i; k++) {
                                if (toks[k].type == TOK_WORD && c.argc < MAX_ARGS) c.argv[c.argc++] = toks[k].text;
                            }
                            c.argv[c.argc] = NULL;
                            int st = builtin_cd(&c);
                            prev_status = st; have_prev = 1;
                        } else if (toks[seg_start].type == TOK_WORD && strcmp(toks[seg_start].text, "history") == 0) {
                            int n = -1;
                            if (seg_start + 1 < i && toks[seg_start + 1].type == TOK_WORD) n = atoi(toks[seg_start + 1].text);
                            print_history(n);
                            prev_status = 0; have_prev = 1;
                        } else {
                            Pipeline pl;
                            if (parse_pipeline(seg_start, i, &pl) != 0) {
                                fprintf(stderr, "Invalid Command\n");
                                prev_status = 1; have_prev = 1;
                            } else {
                                int st = run_pipeline(&pl);
                                prev_status = st; have_prev = 1;
                            }
                        }
                    } else {
                        /* skipped: doesn't change prev_status/have_prev meaning
                         * for the *next* connector decision; keep previous. */
                    }
                }
                if (i < ntoks) pending_connector = toks[i].type;
                seg_start = i + 1;
            }
        }

        for (int i = 0; i < ntoks; i++) free(toks[i].text);
    }
    return 0;
}
