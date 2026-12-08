/* A single program with one mode per behaviour the cluster has to handle. */
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>

static void touch_memory(size_t mb_per_step, int steps) {
    for (int i = 0; i < steps; i++) {
        char *p = malloc(mb_per_step << 20);
        if (p) memset(p, 1, mb_per_step << 20);
        usleep(50000);
    }
}

/* Counts to limit, saving progress so a restarted copy resumes instead of starting over. */
static int count(int limit) {
    const char *dir = getenv("DCC_CHECKPOINT_DIR");
    char state[512], tmp[512];
    snprintf(state, sizeof(state), "%s/state", dir ? dir : ".");
    snprintf(tmp, sizeof(tmp), "%s/state.tmp", dir ? dir : ".");

    int i = 0;
    FILE *f = fopen(state, "r");
    if (f) {
        if (fscanf(f, "%d", &i) == 1) printf("resumed at %d\n", i);
        fclose(f);
    }

    while (i < limit) {
        printf("step %d\n", ++i);
        fflush(stdout);
        f = fopen(tmp, "w");
        if (f) {
            fprintf(f, "%d\n", i);
            fclose(f);
            rename(tmp, state);
        }
        usleep(300000);
    }
    return 0;
}

int main(int argc, char **argv) {
    const char *mode = argc > 1 ? argv[1] : "hello";
    int n = argc > 2 ? atoi(argv[2]) : 0;
    setvbuf(stdout, NULL, _IOLBF, 0);

    if (strcmp(mode, "hello") == 0) {
        puts("hello from the cluster");
    } else if (strcmp(mode, "sleep") == 0) {
        puts("sleeping");
        sleep(n);
        puts("awake");
    } else if (strcmp(mode, "exit") == 0) {
        return n;
    } else if (strcmp(mode, "segv") == 0) {
        raise(SIGSEGV);
    } else if (strcmp(mode, "spin") == 0) {
        for (volatile unsigned long x = 0;; x++) {}
    } else if (strcmp(mode, "leak") == 0) {
        touch_memory(10, 100);
        sleep(5);
    } else if (strcmp(mode, "forkleak") == 0) {
        /* the memory is held by a child, not by the process the worker started */
        if (fork() == 0) {
            touch_memory(10, 100);
            sleep(5);
            _exit(0);
        }
        wait(NULL);
    } else if (strcmp(mode, "forkshare") == 0) {
        /* four children share one block of memory with their parent */
        char *p = malloc(40 << 20);
        if (!p) return 1;
        memset(p, 1, 40 << 20);
        for (int i = 0; i < 4; i++) {
            if (fork() == 0) {
                sleep(2);
                _exit(0);
            }
        }
        while (wait(NULL) > 0) {}
    } else if (strcmp(mode, "count") == 0) {
        return count(n);
    } else if (strcmp(mode, "orphan") == 0 && argc > 2) {
        /* leaves a process behind that would create a file if it were allowed to live */
        if (fork() == 0) {
            sleep(2);
            FILE *f = fopen(argv[2], "w");
            if (f) fclose(f);
            _exit(0);
        }
    } else if (strcmp(mode, "linkstate") == 0 && argc > 2) {
        /* points the checkpoint at a file the job does not own */
        char state[512];
        snprintf(state, sizeof(state), "%s/state", getenv("DCC_CHECKPOINT_DIR"));
        if (symlink(argv[2], state) != 0) return 1;
        sleep(1);
    } else if (strcmp(mode, "env") == 0 && argc > 2) {
        const char *value = getenv(argv[2]);
        printf("%s=%s\n", argv[2], value ? value : "(unset)");
    } else if (strcmp(mode, "pwd") == 0) {
        char cwd[512];
        if (!getcwd(cwd, sizeof(cwd))) return 1;
        printf("cwd=%s\n", cwd);
    } else if (strcmp(mode, "whoami") == 0) {
        printf("uid=%d\n", (int)getuid());
    } else if (strcmp(mode, "write") == 0 && argc > 2) {
        FILE *f = fopen(argv[2], "w");
        puts(f ? "write allowed" : "write denied");
        if (f) fclose(f);
    } else {
        return 64;
    }
    return 0;
}
