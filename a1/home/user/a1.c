/* ============================================================
 * MTL458 - Custom Shell Implementation
 * ============================================================ */

#define _POSIX_C_SOURCE 200809L

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <ctype.h>
#include <unistd.h>
#include <fcntl.h>
#include <limits.h>
#include <sys/types.h>
#include <sys/wait.h>

#ifndef PATH_MAX
#define PATH_MAX 4096
#endif

#define MAX_LINE      2100
#define MAX_ARGS      101
#define MAX_OPERATORS 100
#define MAX_STAGES    101
#define MAX_SEGMENTS  101
#define MAX_HISTORY   2048

enum OperatorType {
    OP_PIPE,
    OP_INPUT,
    OP_OUTPUT,
    OP_APPEND,
    OP_SEMICOLON,
    OP_AND,
    OP_OR
};

enum OperatorType get_operator_type(char *line, int *length) {
    if (line[0] == '&' && line[1] == '&') { *length = 2; return OP_AND; }
    if (line[0] == '|' && line[1] == '|') { *length = 2; return OP_OR; }
    if (line[0] == '>' && line[1] == '>') { *length = 2; return OP_APPEND; }
    if (line[0] == '|') { *length = 1; return OP_PIPE; }
    if (line[0] == '<') { *length = 1; return OP_INPUT; }
    if (line[0] == '>') { *length = 1; return OP_OUTPUT; }
    if (line[0] == ';') { *length = 1; return OP_SEMICOLON; }
    *length = 0;
    return -1;
}

struct Operator {
    int right_start;
    enum OperatorType type;
};

int is_whitespace(char c) { return c == ' ' || c == '\n' || c == '\t' || c == '\r'; }
int is_operator(char c) { return c == '&' || c == '>' || c == '<' || c == ';' || c == '|'; }

int record_operator(struct Operator *operators, int *operator_count,
                     int right_start, enum OperatorType type) {
    if (*operator_count >= MAX_OPERATORS) return -1;
    operators[*operator_count].right_start = right_start;
    operators[*operator_count].type = type;
    (*operator_count)++;
    return 0;
}

int tokenize(char *line, char **tokens, struct Operator *operators,
             int *operator_count, int *malformed) {
    int i = 0;
    int token_count = 0;

    while (line[i] != '\0') {
        if (is_whitespace(line[i])) { i++; continue; }

        if (is_operator(line[i])) {
            int length;
            enum OperatorType type = get_operator_type(&line[i], &length);

            /* An operator-looking character that doesn't form any
             * recognized operator (only a lone '&' can hit this,
             * since '&&', '||', '>>', '|', '<', '>', ';' are all
             * handled above). Without this check, `i += 0` would
             * spin forever re-examining the same character. */
            if (length == 0) { *malformed = 1; break; }

            if (record_operator(operators, operator_count, token_count, type) != 0) {
                *malformed = 1;
                break;
            }

            i += length;
            continue;
        }

        /* Ordinary word: scan until whitespace or an operator start. */
        int start = i;
        while (line[i] != '\0' && !is_operator(line[i]) && !is_whitespace(line[i])) i++;

        /* If the word runs right up against an operator with no space
         * in between (e.g. "a&&b"), classify that operator NOW, while
         * the buffer at line[i] is still untouched. If we deferred
         * this to the next loop iteration after null-terminating the
         * word here, we'd have already overwritten the operator's
         * first character with '\0' and corrupted it (this was the
         * actual bug: "a" got null-terminated at the first '&', but
         * then i was advanced past only that one destroyed byte,
         * leaving a lone unrecognized '&' behind). */
        int op_length = 0;
        enum OperatorType op_type = OP_PIPE;
        if (line[i] != '\0' && is_operator(line[i])) {
            op_type = get_operator_type(&line[i], &op_length);
            if (op_length == 0) { *malformed = 1; break; }
        }

        if (token_count >= MAX_ARGS - 1) { *malformed = 1; break; }

        int had_delim = (line[i] != '\0');
        if (had_delim) line[i] = '\0'; /* terminate the word */

        tokens[token_count] = &line[start];
        token_count++;

        if (op_length > 0) {
            /* We already classified this operator above, so it's
             * safe that its first byte just got overwritten by the
             * word's terminating '\0' -- skip its full width. */
            if (record_operator(operators, operator_count, token_count, op_type) != 0) {
                *malformed = 1;
                break;
            }
            i += op_length;
        } else if (had_delim) {
            i++; /* consumed a single whitespace character */
        }
        /* else: word ran to the end of the string; line[i] is
         * already '\0' and the outer loop will exit naturally. */
    }

    tokens[token_count] = NULL;
    return token_count;
}

int validate_operators(struct Operator *ops, int op_count, int token_count) {
    if (op_count == 0) return 0;
    if (ops[0].right_start == 0) return -1;
    if (ops[op_count - 1].right_start == token_count) return -1;
    for (int i = 1; i < op_count; i++) {
        if (ops[i].right_start == ops[i - 1].right_start) return -1;
    }
    return 0;
}

typedef struct {
    char *argv[MAX_ARGS];
    int   argc;
    char *input_file;
    char *output_file;
    int   append;
} Stage;

typedef struct {
    Stage stages[MAX_STAGES];
    int   stage_count;
    int   connector;
} Segment;

int finalize_stage(char **tokens, int start, int end,
                    int in_tok, int out_tok, int have_in, int have_out,
                    int append, Stage *stage) {

    if (have_in && (in_tok < start || in_tok >= end)) return -1;
    if (have_out && (out_tok < start || out_tok >= end)) return -1;

    stage->argc = 0;
    for (int i = start; i < end; i++) {
        if ((have_in && i == in_tok) || (have_out && i == out_tok)) continue;
        if (stage->argc >= MAX_ARGS - 1) return -1;
        stage->argv[stage->argc++] = tokens[i];
    }
    stage->argv[stage->argc] = NULL;

    if (stage->argc == 0) return -1;

    stage->input_file  = have_in  ? tokens[in_tok]  : NULL;
    stage->output_file = have_out ? tokens[out_tok] : NULL;
    stage->append      = append;

    return 0;
}

int build_segments(char **tokens, int token_count,
                    struct Operator *ops, int op_count,
                    Segment *segments, int *segment_count) {

    int stage_start = 0;
    int in_tok = -1, out_tok = -1, append = 0;
    int have_in = 0, have_out = 0;

    *segment_count = 0;
    Segment *seg = &segments[0];
    seg->stage_count = 0;
    seg->connector = -1;

    for (int i = 0; i < op_count; i++) {
        struct Operator *op = &ops[i];

        if (op->type == OP_INPUT) {
            if (have_in) return -1;
            have_in = 1;
            in_tok = op->right_start;

        } else if (op->type == OP_OUTPUT || op->type == OP_APPEND) {
            if (have_out) return -1;
            have_out = 1;
            out_tok = op->right_start;
            append = (op->type == OP_APPEND);

        } else if (op->type == OP_PIPE) {
            if (seg->stage_count >= MAX_STAGES) return -1;
            if (finalize_stage(tokens, stage_start, op->right_start,
                                in_tok, out_tok, have_in, have_out, append,
                                &seg->stages[seg->stage_count]) != 0) return -1;
            seg->stage_count++;

            stage_start = op->right_start;
            in_tok = -1; out_tok = -1; have_in = 0; have_out = 0; append = 0;

        } else {
            if (seg->stage_count >= MAX_STAGES) return -1;
            if (finalize_stage(tokens, stage_start, op->right_start,
                                in_tok, out_tok, have_in, have_out, append,
                                &seg->stages[seg->stage_count]) != 0) return -1;
            seg->stage_count++;

            (*segment_count)++;
            if (*segment_count >= MAX_SEGMENTS) return -1;

            Segment *next_seg = &segments[*segment_count];
            next_seg->stage_count = 0;
            next_seg->connector = op->type;
            seg = next_seg;

            stage_start = op->right_start;
            in_tok = -1; out_tok = -1; have_in = 0; have_out = 0; append = 0;
        }
    }

    if (seg->stage_count >= MAX_STAGES) return -1;
    if (finalize_stage(tokens, stage_start, token_count,
                        in_tok, out_tok, have_in, have_out, append,
                        &seg->stages[seg->stage_count]) != 0) return -1;
    seg->stage_count++;
    (*segment_count)++;

    return 0;
}

static char history[MAX_HISTORY][MAX_LINE];
static int  history_count = 0;

static char home_dir[PATH_MAX];
static char prev_cwd[PATH_MAX];
static int  have_prev_cwd = 0;

void record_history(const char *raw_line) {
    if (history_count >= MAX_HISTORY) return;
    strncpy(history[history_count], raw_line, MAX_LINE - 1);
    history[history_count][MAX_LINE - 1] = '\0';
    history_count++;
}

int builtin_cd(char **argv, int argc) {
    char oldcwd[PATH_MAX];
    if (getcwd(oldcwd, sizeof(oldcwd)) == NULL) {
        fprintf(stderr, "Invalid Command\n");
        return 1;
    }

    if (argc > 2) {
        fprintf(stderr, "Invalid Command\n");
        return 1;
    }

    if (argc == 1) {
        if (chdir(home_dir) != 0) { fprintf(stderr, "Invalid Command\n"); return 1; }
        strncpy(prev_cwd, oldcwd, sizeof(prev_cwd) - 1);
        prev_cwd[sizeof(prev_cwd) - 1] = '\0';
        have_prev_cwd = 1;
        return 0;
    }

    char *arg = argv[1];

    if (strcmp(arg, "~") == 0) {
        if (chdir(home_dir) != 0) { fprintf(stderr, "Invalid Command\n"); return 1; }
        strncpy(prev_cwd, oldcwd, sizeof(prev_cwd) - 1);
        prev_cwd[sizeof(prev_cwd) - 1] = '\0';
        have_prev_cwd = 1;
        return 0;
    }

    if (strcmp(arg, "-") == 0) {
        if (!have_prev_cwd) { fprintf(stderr, "Invalid Command\n"); return 1; }
        if (chdir(prev_cwd) != 0) { fprintf(stderr, "Invalid Command\n"); return 1; }

        char newcwd[PATH_MAX];
        if (getcwd(newcwd, sizeof(newcwd)) == NULL) { fprintf(stderr, "Invalid Command\n"); return 1; }

        strncpy(prev_cwd, oldcwd, sizeof(prev_cwd) - 1);
        prev_cwd[sizeof(prev_cwd) - 1] = '\0';
        have_prev_cwd = 1;

        printf("%s\n", newcwd);
        return 0;
    }

    if (strcmp(arg, ".") == 0) {
        if (chdir(".") != 0) { fprintf(stderr, "Invalid Command\n"); return 1; }
        strncpy(prev_cwd, oldcwd, sizeof(prev_cwd) - 1);
        prev_cwd[sizeof(prev_cwd) - 1] = '\0';
        have_prev_cwd = 1;
        return 0;
    }

    if (strcmp(arg, "..") == 0) {
        if (chdir("..") != 0) { fprintf(stderr, "Invalid Command\n"); return 1; }
        strncpy(prev_cwd, oldcwd, sizeof(prev_cwd) - 1);
        prev_cwd[sizeof(prev_cwd) - 1] = '\0';
        have_prev_cwd = 1;
        return 0;
    }

    if (chdir(arg) != 0) { fprintf(stderr, "Invalid Command\n"); return 1; }
    strncpy(prev_cwd, oldcwd, sizeof(prev_cwd) - 1);
    prev_cwd[sizeof(prev_cwd) - 1] = '\0';
    have_prev_cwd = 1;
    return 0;
}

int builtin_history(char **argv, int argc) {
    if (argc == 1) {
        for (int i = 0; i < history_count; i++) printf("%s\n", history[i]);
        return 0;
    }

    if (argc == 2) {
        char *s = argv[1];
        if (*s == '\0') { fprintf(stderr, "Invalid Command\n"); return 1; }
        for (char *p = s; *p; p++) {
            if (!isdigit((unsigned char)*p)) { fprintf(stderr, "Invalid Command\n"); return 1; }
        }

        long n = strtol(s, NULL, 10);
        if (n <= 0) { fprintf(stderr, "Invalid Command\n"); return 1; }

        int start = history_count - (int)n;
        if (start < 0) start = 0;

        for (int i = start; i < history_count; i++) printf("%s\n", history[i]);
        return 0;
    }

    fprintf(stderr, "Invalid Command\n");
    return 1;
}

/* Mimics execvp()'s command resolution (absolute/relative path with a
 * '/', or a PATH search) WITHOUT forking or exec'ing. Used so the
 * parent can decide, synchronously and in left-to-right stage order,
 * whether a pipeline stage's command exists at all -- see the
 * comment in run_pipeline() for why this matters. */
int command_resolvable(const char *cmd) {
    if (cmd == NULL || cmd[0] == '\0') return 0;

    if (strchr(cmd, '/') != NULL) {
        return access(cmd, X_OK) == 0;
    }

    const char *path_env = getenv("PATH");
    if (path_env == NULL) path_env = "/bin:/usr/bin";

    char path_copy[4096];
    strncpy(path_copy, path_env, sizeof(path_copy) - 1);
    path_copy[sizeof(path_copy) - 1] = '\0';

    char full_path[PATH_MAX];
    char *saveptr = NULL;
    char *dir = strtok_r(path_copy, ":", &saveptr);
    while (dir != NULL) {
        if (dir[0] == '\0') dir = ".";
        int n = snprintf(full_path, sizeof(full_path), "%s/%s", dir, cmd);
        if (n > 0 && (size_t)n < sizeof(full_path) && access(full_path, X_OK) == 0) {
            return 1;
        }
        dir = strtok_r(NULL, ":", &saveptr);
    }
    return 0;
}

int apply_redirection(Stage *stage) {
    if (stage->input_file) {
        int fd = open(stage->input_file, O_RDONLY);
        if (fd < 0) { fprintf(stderr, "Invalid Command\n"); return -1; }
        if (dup2(fd, STDIN_FILENO) < 0) { fprintf(stderr, "Invalid Command\n"); close(fd); return -1; }
        close(fd);
    }

    if (stage->output_file) {
        int flags = O_WRONLY | O_CREAT | (stage->append ? O_APPEND : O_TRUNC);
        int fd = open(stage->output_file, flags, 0644);
        if (fd < 0) { fprintf(stderr, "Invalid Command\n"); return -1; }
        if (dup2(fd, STDOUT_FILENO) < 0) { fprintf(stderr, "Invalid Command\n"); close(fd); return -1; }
        close(fd);
    }

    return 0;
}

int run_single(Stage *stage) {
    pid_t pid = fork();

    if (pid < 0) {
        fprintf(stderr, "Invalid Command\n");
        return 1;
    }

    if (pid == 0) {
        if (apply_redirection(stage) != 0) { fflush(stdout); _exit(1); }
        execvp(stage->argv[0], stage->argv);
        fprintf(stderr, "Invalid Command\n");
        fflush(stdout);
        _exit(1);
    }

    int status;
    waitpid(pid, &status, 0);
    if (WIFEXITED(status)) return WEXITSTATUS(status);
    return 1;
}

int run_pipeline(Stage *stages, int count) {
    int pipefd[MAX_STAGES - 1][2];

    for (int i = 0; i < count - 1; i++) {
        if (pipe(pipefd[i]) < 0) {
            fprintf(stderr, "Invalid Command\n");
            for (int j = 0; j < i; j++) { close(pipefd[j][0]); close(pipefd[j][1]); }
            return 1;
        }
    }

    static pid_t pids[MAX_STAGES];
    static int   unresolved[MAX_STAGES];

    for (int i = 0; i < count; i++) {
        /* Check whether this stage's command exists BEFORE forking
         * it, strictly in left-to-right order. This is what makes
         * the diagnostic ordering deterministic: if we instead only
         * discovered "command not found" inside the forked child (via
         * a failing execvp()), that discovery races against every
         * sibling stage's own process -- including LATER, valid
         * stages -- and the OS scheduler is free to let a later
         * stage's output (e.g. "echo a") reach the terminal before an
         * earlier stage's failure message does. Resolving it here, in
         * the single-threaded parent, guarantees this stage's message
         * (if any) is written before stage i+1 is ever forked. */
        unresolved[i] = !command_resolvable(stages[i].argv[0]);
        if (unresolved[i]) {
            fprintf(stderr, "Invalid Command\n");
        }

        pid_t pid = fork();

        if (pid < 0) {
            fprintf(stderr, "Invalid Command\n");
            pids[i] = -1;
            continue;
        }

        if (pid == 0) {
            if (i > 0 && dup2(pipefd[i - 1][0], STDIN_FILENO) < 0) {
                fprintf(stderr, "Invalid Command\n");
                for (int j = 0; j < count - 1; j++) { close(pipefd[j][0]); close(pipefd[j][1]); }
                fflush(stdout);
                _exit(1);
            }
            if (i < count - 1 && dup2(pipefd[i][1], STDOUT_FILENO) < 0) {
                fprintf(stderr, "Invalid Command\n");
                for (int j = 0; j < count - 1; j++) { close(pipefd[j][0]); close(pipefd[j][1]); }
                fflush(stdout);
                _exit(1);
            }

            if (apply_redirection(&stages[i]) != 0) {
                for (int j = 0; j < count - 1; j++) { close(pipefd[j][0]); close(pipefd[j][1]); }
                fflush(stdout);
                _exit(1);
            }

            for (int j = 0; j < count - 1; j++) { close(pipefd[j][0]); close(pipefd[j][1]); }

            if (unresolved[i]) {
                /* The parent already reported this stage; don't
                 * attempt exec and don't print a second diagnostic. */
                fflush(stdout);
                _exit(1);
            }

            execvp(stages[i].argv[0], stages[i].argv);

            /* Resolvable per our pre-check, but exec still failed for
             * some other reason (permissions, ENOEXEC, etc.) -- rare,
             * but still reported. */
            fprintf(stderr, "Invalid Command\n");
            fflush(stdout);
            _exit(1);
        }

        pids[i] = pid;
    }

    for (int i = 0; i < count - 1; i++) { close(pipefd[i][0]); close(pipefd[i][1]); }

    int last_status = 1;
    for (int i = 0; i < count; i++) {
        if (pids[i] < 0) continue;
        int status;
        waitpid(pids[i], &status, 0);
        int code = WIFEXITED(status) ? WEXITSTATUS(status) : 1;
        if (i == count - 1) last_status = code;
    }

    return last_status;
}

int execute_segment(Segment *seg) {
    if (seg->stage_count == 1) {
        Stage *s = &seg->stages[0];

        if (strcmp(s->argv[0], "cd") == 0)      return builtin_cd(s->argv, s->argc);
        if (strcmp(s->argv[0], "history") == 0) return builtin_history(s->argv, s->argc);
        if (strcmp(s->argv[0], "exit") == 0)    exit(0);

        return run_single(s);
    }

    return run_pipeline(seg->stages, seg->stage_count);
}

void execute_segments(Segment *segments, int segment_count) {
    int prev_status = 0;

    for (int i = 0; i < segment_count; i++) {
        Segment *seg = &segments[i];
        int should_run = 1;

        if (i > 0) {
            if (seg->connector == OP_AND)      should_run = (prev_status == 0);
            else if (seg->connector == OP_OR)  should_run = (prev_status != 0);
            else                                should_run = 1;
        }

        if (!should_run) continue;
        prev_status = execute_segment(seg);
    }
}

int main(void) {
    if (getcwd(home_dir, sizeof(home_dir)) == NULL) {
        fprintf(stderr, "Fatal: could not determine home directory\n");
        return 1;
    }

    static char raw_line[MAX_LINE];
    static char work_line[MAX_LINE];
    static char *tokens[MAX_ARGS];
    static struct Operator operators[MAX_OPERATORS];
    static Segment segments[MAX_SEGMENTS];

    while (1) {
        printf("MTL458 > ");
        fflush(stdout);

        if (fgets(raw_line, sizeof(raw_line), stdin) == NULL) break;

        size_t len = strlen(raw_line);
        while (len > 0 && (raw_line[len - 1] == '\n' || raw_line[len - 1] == '\r')) {
            raw_line[--len] = '\0';
        }

        strncpy(work_line, raw_line, sizeof(work_line) - 1);
        work_line[sizeof(work_line) - 1] = '\0';

        int operator_count = 0;
        int malformed = 0;
        int token_count = tokenize(work_line, tokens, operators, &operator_count, &malformed);

        /* A truly blank line (whitespace only, or nothing) has no
         * tokens, no operators, and nothing malformed: that's the
         * spec's "bare Enter" case, and it alone is skipped silently.
         * A line like a lone "&&" also has zero ordinary tokens but
         * DOES have operators, so it must fall through to be
         * reported as Invalid Command and recorded in history. */
        if (token_count == 0 && operator_count == 0 && !malformed) continue;

        record_history(raw_line);

        if (malformed) {
            fprintf(stderr, "Invalid Command\n");
            continue;
        }

        if (validate_operators(operators, operator_count, token_count) != 0) {
            fprintf(stderr, "Invalid Command\n");
            continue;
        }

        int segment_count = 0;
        if (build_segments(tokens, token_count, operators, operator_count,
                            segments, &segment_count) != 0) {
            fprintf(stderr, "Invalid Command\n");
            continue;
        }

        execute_segments(segments, segment_count);
    }

    return 0;
}