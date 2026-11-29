// MTL458 - Custom Shell Implementation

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
#define MAX_LINE_TOKENS 1024
#define MAX_OPERATORS 1024
#define MAX_STAGES    101
#define MAX_SEGMENTS  1024
#define MAX_HISTORY   2048
#define MAX_PIPES_PER_SEGMENT 2

// symbol kinds the tokenizer can produce
enum OperatorType {
    OP_PIPE,
    OP_INPUT,
    OP_OUTPUT,
    OP_APPEND,
    OP_SEMICOLON,
    OP_AND,
    OP_OR
};

// classifies the operator starting at line[0], reports how many chars it ate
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

// one operator's type plus where it sits in the token stream
struct Operator {
    int right_start;
    enum OperatorType type;
};

// character-class checks used by the tokenizer
int is_whitespace(char c) { return c == ' ' || c == '\n' || c == '\t' || c == '\r'; }
int is_operator(char c) { return c == '&' || c == '>' || c == '<' || c == ';' || c == '|'; }

// bounded string copy that's always null-terminated, no strncpy truncation warning
void safe_copy(char *dst, const char *src, size_t dst_size) {
    size_t len = strlen(src);
    if (len >= dst_size) len = dst_size - 1;
    memcpy(dst, src, len);
    dst[len] = '\0';
}

// records one operator into the array, returns -1 if we're out of room
int record_operator(struct Operator *operators, int *operator_count,
                     int right_start, enum OperatorType type) {
    if (*operator_count >= MAX_OPERATORS) return -1;
    operators[*operator_count].right_start = right_start;
    operators[*operator_count].type = type;
    (*operator_count)++;
    return 0;
}

// turns a raw input line into argument tokens plus a list of operators
int tokenize(char *line, char **tokens, struct Operator *operators,
             int *operator_count, int *malformed) {
    int i = 0;
    int token_count = 0;

    while (line[i] != '\0') {
        if (is_whitespace(line[i])) { i++; continue; }

        if (is_operator(line[i])) {
            int length;
            enum OperatorType type = get_operator_type(&line[i], &length);

            // only a lone '&' can hit this, since every real operator is handled above
            if (length == 0) { *malformed = 1; break; }

            if (record_operator(operators, operator_count, token_count, type) != 0) {
                *malformed = 1;
                break;
            }

            i += length;
            continue;
        }

        // ordinary word: scan until whitespace or an operator start
        int start = i;
        while (line[i] != '\0' && !is_operator(line[i]) && !is_whitespace(line[i])) i++;

        // classify an operator sitting directly against this word before we null-terminate the word and destroy it
        int op_length = 0;
        enum OperatorType op_type = OP_PIPE;
        if (line[i] != '\0' && is_operator(line[i])) {
            op_type = get_operator_type(&line[i], &op_length);
            if (op_length == 0) { *malformed = 1; break; }
        }

        if (token_count >= MAX_LINE_TOKENS - 1) { *malformed = 1; break; }

        int had_delim = (line[i] != '\0');
        if (had_delim) line[i] = '\0'; // terminate the word

        tokens[token_count] = &line[start];
        token_count++;

        if (op_length > 0) {
            // already classified above, so it's fine that its first byte just got overwritten by the '\0'
            if (record_operator(operators, operator_count, token_count, op_type) != 0) {
                *malformed = 1;
                break;
            }
            i += op_length;
        } else if (had_delim) {
            i++; // consumed a single whitespace character
        }
        // else: word ran to the end of the string, outer loop exits naturally
    }

    tokens[token_count] = NULL;
    return token_count;
}

// every operator needs a real token on both sides of it, checked here in one generalized pass
int validate_operators(struct Operator *ops, int op_count, int token_count) {
    if (op_count == 0) return 0;
    if (ops[0].right_start == 0) return -1;
    if (ops[op_count - 1].right_start == token_count) return -1;
    for (int i = 1; i < op_count; i++) {
        if (ops[i].right_start == ops[i - 1].right_start) return -1;
    }
    return 0;
}

// one command's argv plus its own redirection info
typedef struct {
    char *argv[MAX_ARGS];
    int   argc;
    char *input_file;
    char *output_file;
    int   append;
} Stage;

// one or more Stages chained by pipes, plus the operator that connects this Segment to the one before it
typedef struct {
    Stage stages[MAX_STAGES];
    int   stage_count;
    int   connector;
} Segment;

// builds one stage's argv from a token range, pulling out redirection filenames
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

    // nothing left to run once the redirection tokens are stripped out
    if (stage->argc == 0) return -1;

    stage->input_file  = have_in  ? tokens[in_tok]  : NULL;
    stage->output_file = have_out ? tokens[out_tok] : NULL;
    stage->append      = append;

    return 0;
}

// walks the operator list once: pipes split stages, ; && || split segments, redirection ops just attach to the current stage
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
            if (have_in) return -1; // duplicate input redirection
            have_in = 1;
            in_tok = op->right_start;

        } else if (op->type == OP_OUTPUT || op->type == OP_APPEND) {
            if (have_out) return -1; // duplicate output redirection
            have_out = 1;
            out_tok = op->right_start;
            append = (op->type == OP_APPEND);

        } else if (op->type == OP_PIPE) {
            // pipe closes the current stage but the segment continues. Pipes more than 2 are invalid.
            if (seg->stage_count >= MAX_PIPES_PER_SEGMENT) return -1;
            if (seg->stage_count >= MAX_STAGES) return -1;
            if (finalize_stage(tokens, stage_start, op->right_start,
                                in_tok, out_tok, have_in, have_out, append,
                                &seg->stages[seg->stage_count]) != 0) return -1;
            seg->stage_count++;

            stage_start = op->right_start;
            in_tok = -1; out_tok = -1; have_in = 0; have_out = 0; append = 0;

        } else {
            // ; && || close out both the stage and the segment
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

    // whatever's left after the last operator becomes the final stage/segment
    if (seg->stage_count >= MAX_STAGES) return -1;
    if (finalize_stage(tokens, stage_start, token_count,
                        in_tok, out_tok, have_in, have_out, append,
                        &seg->stages[seg->stage_count]) != 0) return -1;
    seg->stage_count++;
    (*segment_count)++;

    return 0;
}

// shell-wide state: command history and cwd tracking
static char history[MAX_HISTORY][MAX_LINE];
static int  history_count = 0;

static char home_dir[PATH_MAX];
static char prev_cwd[PATH_MAX];
static int  have_prev_cwd = 0;

// appends one raw line to the history buffer; once full, evicts the oldest entry so history always holds the MAX_HISTORY most recent commands
void record_history(const char *raw_line) {
    if (history_count >= MAX_HISTORY) {
        memmove(history[0], history[1], (MAX_HISTORY - 1) * MAX_LINE);
        history_count = MAX_HISTORY - 1;
    }
    safe_copy(history[history_count], raw_line, MAX_LINE);
    history_count++;
}

// cd --, ~, -, ., .., and path forms, runs in the shell's own process so it can change its own cwd
int builtin_cd(char **argv, int argc) {
    char oldcwd[PATH_MAX];
    if (getcwd(oldcwd, sizeof(oldcwd)) == NULL) {
        printf("Invalid Command\n");
        return 1;
    }

    if (argc > 2) {
        printf("Invalid Command\n"); // more than one path argument isn't valid
        return 1;
    }

    if (argc == 1) {
        if (chdir(home_dir) != 0) { printf("Invalid Command\n"); return 1; } // bare cd -> home
        safe_copy(prev_cwd, oldcwd, sizeof(prev_cwd));
        have_prev_cwd = 1;
        return 0;
    }

    char *arg = argv[1];

    if (strcmp(arg, "~") == 0) {
        if (chdir(home_dir) != 0) { printf("Invalid Command\n"); return 1; }
        safe_copy(prev_cwd, oldcwd, sizeof(prev_cwd));
        have_prev_cwd = 1;
        return 0;
    }

    if (strcmp(arg, "-") == 0) {
        if (!have_prev_cwd) { printf("Invalid Command\n"); return 1; }
        if (chdir(prev_cwd) != 0) { printf("Invalid Command\n"); return 1; }

        char newcwd[PATH_MAX];
        if (getcwd(newcwd, sizeof(newcwd)) == NULL) { printf("Invalid Command\n"); return 1; }

        safe_copy(prev_cwd, oldcwd, sizeof(prev_cwd));
        have_prev_cwd = 1;

        printf("%s\n", newcwd); // this is the one form of cd that prints something
        return 0;
    }

    if (strcmp(arg, ".") == 0) {
        if (chdir(".") != 0) { printf("Invalid Command\n"); return 1; } // no-op, but still has to be accepted
        safe_copy(prev_cwd, oldcwd, sizeof(prev_cwd));
        have_prev_cwd = 1;
        return 0;
    }

    if (strcmp(arg, "..") == 0) {
        if (chdir("..") != 0) { printf("Invalid Command\n"); return 1; }
        safe_copy(prev_cwd, oldcwd, sizeof(prev_cwd));
        have_prev_cwd = 1;
        return 0;
    }

    // anything else is treated as a relative or absolute path
    if (chdir(arg) != 0) { printf("Invalid Command\n"); return 1; }
    safe_copy(prev_cwd, oldcwd, sizeof(prev_cwd));
    have_prev_cwd = 1;
    return 0;
}

// history/history n builtin
int builtin_history(char **argv, int argc) {
    if (argc == 1) {
        for (int i = 0; i < history_count; i++) printf("%s\n", history[i]);
        return 0;
    }

    if (argc == 2) {
        char *s = argv[1];
        if (*s == '\0') { printf("Invalid Command\n"); return 1; }
        for (char *p = s; *p; p++) {
            if (!isdigit((unsigned char)*p)) { printf("Invalid Command\n"); return 1; } // argv[1] has to be a plain positive integer
        }

        long n = strtol(s, NULL, 10);
        if (n <= 0) { printf("Invalid Command\n"); return 1; }

        int start = history_count - (int)n;
        if (start < 0) start = 0;

        for (int i = start; i < history_count; i++) printf("%s\n", history[i]);
        return 0;
    }

    printf("Invalid Command\n");
    return 1;
}

// mimics execvp()'s command resolution without actually forking or exec
int command_resolvable(const char *cmd) {
    if (cmd == NULL || cmd[0] == '\0') return 0;

    if (strchr(cmd, '/') != NULL) {
        return access(cmd, X_OK) == 0; // path with a slash: check it directly, no PATH search
    }

    const char *path_env = getenv("PATH");
    if (path_env == NULL) path_env = "/bin:/usr/bin";

    char path_copy[4096];
    safe_copy(path_copy, path_env, sizeof(path_copy));

    char full_path[PATH_MAX];
    char *saveptr = NULL;
    char *dir = strtok_r(path_copy, ":", &saveptr);
    while (dir != NULL) {
        if (dir[0] == '\0') dir = "."; // empty PATH component means cwd
        int n = snprintf(full_path, sizeof(full_path), "%s/%s", dir, cmd);
        if (n > 0 && (size_t)n < sizeof(full_path) && access(full_path, X_OK) == 0) {
            return 1;
        }
        dir = strtok_r(NULL, ":", &saveptr);
    }
    return 0;
}

// Redirects this command's standard input/output. Call in the child after fork(),
// so the shell itself keeps its original stdin and stdout.
int apply_redirection(Stage *stage) {
    if (stage->input_file) {
        int fd = open(stage->input_file, O_RDONLY); // Open the file that will become stdin.
        if (fd < 0) { printf("Invalid Command\n"); return -1; }
        if (dup2(fd, STDIN_FILENO) < 0) { printf("Invalid Command\n"); close(fd); return -1; } // Make stdin read from this file.
        close(fd); // stdin now refers to the same open file, so this extra descriptor is no longer needed.
    }

    if (stage->output_file) {
        // Create the file if needed; append with >>, otherwise truncate with >.
        int flags = O_WRONLY | O_CREAT | (stage->append ? O_APPEND : O_TRUNC);
        int fd = open(stage->output_file, flags, 0644); // 0644 is the creation permission before umask is applied.
        if (fd < 0) { printf("Invalid Command\n"); return -1; }
        if (dup2(fd, STDOUT_FILENO) < 0) { printf("Invalid Command\n"); close(fd); return -1; } // Send stdout to the file.
        close(fd);
    }

    return 0;
}

// Runs one command without a pipeline. stage holds its argv and any redirection files.
// Returns the command's exit code, or 1 if starting it fails.
int run_single(Stage *stage) {
    // resolve before touching any redirection file: a command that won't run at all shouldn't get to open/truncate the output file first
    if (!command_resolvable(stage->argv[0])) {
        printf("Invalid Command\n");
        fflush(stdout); // flush now, otherwise a later fork()+exec() can outrun this buffered text
        return 1;
    }

    pid_t pid = fork(); // Parent gets the child's PID; the new child gets 0.

    if (pid < 0) {
        printf("Invalid Command\n"); // fork() itself failed
        fflush(stdout); // flush before any later segment gets to fork()/exec()
        return 1;
    }

    if (pid == 0) {
        if (apply_redirection(stage) != 0) { fflush(stdout); _exit(1); }
        execvp(stage->argv[0], stage->argv); // Replace this child with the command; argv is its argument list.
        printf("Invalid Command\n"); // resolvable per the pre-check, but exec still failed for some other reason
        fflush(stdout);
        _exit(1);
    }

    int status;
    waitpid(pid, &status, 0); // Wait for this child and collect its exit status.
    if (WIFEXITED(status)) return WEXITSTATUS(status);
    return 1;
}

// Runs count commands connected by pipes. stages contains the commands in order;
// returns the last command's exit status (used by && and ||).
int run_pipeline(Stage *stages, int count) {
    int pipefd[MAX_STAGES - 1][2];

    for (int i = 0; i < count - 1; i++) {
        if (pipe(pipefd[i]) < 0) { // Each pipe has a read end [0] and a write end [1].
            printf("Invalid Command\n");
            fflush(stdout); // flush before any later segment gets to fork()/exec()
            for (int j = 0; j < i; j++) { close(pipefd[j][0]); close(pipefd[j][1]); }
            return 1;
        }
    }

    static pid_t pids[MAX_STAGES];
    static int   unresolved[MAX_STAGES];

    for (int i = 0; i < count; i++) {
        // resolve each stage's command before forking it, left to right, so error output stays in a deterministic order
        unresolved[i] = !command_resolvable(stages[i].argv[0]);
        if (unresolved[i]) {
            printf("Invalid Command\n");
            fflush(stdout); // flush before fork() so the child doesn't inherit and re-emit this line
        }

        pid_t pid = fork(); // Start one child process for this command in the pipeline.

        if (pid < 0) {
            printf("Invalid Command\n"); // this stage couldn't be forked, the others still run
            fflush(stdout); // flush before the next iteration's fork() picks it up
            pids[i] = -1;
            continue;
        }

        if (pid == 0) {
            // Read this command's input from the previous command, if there is one.
            if (i > 0 && dup2(pipefd[i - 1][0], STDIN_FILENO) < 0) {
                printf("Invalid Command\n");
                for (int j = 0; j < count - 1; j++) { close(pipefd[j][0]); close(pipefd[j][1]); }
                fflush(stdout);
                _exit(1);
            }
            // Send this command's output to the next command, if there is one.
            if (i < count - 1 && dup2(pipefd[i][1], STDOUT_FILENO) < 0) {
                printf("Invalid Command\n");
                for (int j = 0; j < count - 1; j++) { close(pipefd[j][0]); close(pipefd[j][1]); }
                fflush(stdout);
                _exit(1);
            }

            if (apply_redirection(&stages[i]) != 0) { // Explicit < or > redirection takes precedence over the pipe.
                for (int j = 0; j < count - 1; j++) { close(pipefd[j][0]); close(pipefd[j][1]); }
                fflush(stdout);
                _exit(1);
            }

            // close every pipe fd we don't need before we can block on I/O, otherwise nobody ever sees EOF
            for (int j = 0; j < count - 1; j++) { close(pipefd[j][0]); close(pipefd[j][1]); }

            if (unresolved[i]) {
                fflush(stdout); // parent already reported this one, don't print a second diagnostic
                _exit(1);
            }

            execvp(stages[i].argv[0], stages[i].argv); // Replace the child with this pipeline command.

            printf("Invalid Command\n"); // resolvable per the pre-check, but exec still failed for some other reason
            fflush(stdout);
            _exit(1);
        }

        pids[i] = pid;
    }

    // The parent doesn't read/write the pipeline; closing its copies lets commands see EOF.
    for (int i = 0; i < count - 1; i++) { close(pipefd[i][0]); close(pipefd[i][1]); }

    int last_status = 1;
    for (int i = 0; i < count; i++) {
        if (pids[i] < 0) continue;
        int status;
        waitpid(pids[i], &status, 0); // Reap each child so it doesn't remain a zombie.
        int code = WIFEXITED(status) ? WEXITSTATUS(status) : 1;
        if (i == count - 1) last_status = code;
    }

    return last_status;
}

// Runs one parsed segment: a builtin, one external command, or a pipeline.
// seg contains the commands and operators for this segment.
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

// Runs segments left-to-right. segments is the parsed command list, and
// segment_count is its length; && / || depend on the previous segment's status.
void execute_segments(Segment *segments, int segment_count) {
    int prev_status = 0;

    for (int i = 0; i < segment_count; i++) {
        Segment *seg = &segments[i];
        int should_run = 1;

        if (i > 0) { // Decide whether this segment runs based on its connector.
            if (seg->connector == OP_AND)      should_run = (prev_status == 0);
            else if (seg->connector == OP_OR)  should_run = (prev_status != 0);
            else                                should_run = 1; // ';' always runs
        }

        if (!should_run) continue;
        prev_status = execute_segment(seg);
        fflush(stdout); // guarantee this segment's output is out before the next one forks/execs
    }
}

// prompt/read/parse/execute loop
int main(void) {
    if (getcwd(home_dir, sizeof(home_dir)) == NULL) {
        fprintf(stderr, "Fatal: could not determine home directory\n");
        return 1;
    }

    // static so these live off the stack, MAX_SEGMENTS * MAX_STAGES * MAX_ARGS pointers is too big for it
    static char raw_line[MAX_LINE];
    static char work_line[MAX_LINE];
    static char *tokens[MAX_LINE_TOKENS];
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

        safe_copy(work_line, raw_line, sizeof(work_line)); // tokenize() mutates in place, keep raw_line clean for history

        int operator_count = 0;
        int malformed = 0;
        int token_count = tokenize(work_line, tokens, operators, &operator_count, &malformed);

        // a lone "&&" has zero tokens but a real operator, so it still needs to fall through to Invalid Command
        if (token_count == 0 && operator_count == 0 && !malformed) continue;

        record_history(raw_line);

        if (malformed) {
            printf("Invalid Command\n");
            continue;
        }

        if (validate_operators(operators, operator_count, token_count) != 0) {
            printf("Invalid Command\n");
            continue;
        }

        int segment_count = 0;
        if (build_segments(tokens, token_count, operators, operator_count,
                            segments, &segment_count) != 0) {
            printf("Invalid Command\n");
            continue;
        }

        execute_segments(segments, segment_count);
    }

    return 0;
}