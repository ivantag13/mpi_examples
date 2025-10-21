#include <mpi.h>
#include <stdio.h>
#include <stdbool.h>

#define TAG_TOKEN 1
#define TAG_WORK 2

enum { WHITE, BLACK, PINK, RED };
int rank, size;
int sent_chunks = 0, received_chunks = 0;
int local_work = 5;  // Simulated work units
int token_color = WHITE;

// Function to simulate work
void do_work() {
    for (int i = 0; i < local_work; i++) {
        printf("Process %d is working on unit %d\n", rank, i);
    }
    local_work = 0;  // Mark work as done
}

// Function to pass the token (safe handling)
void pass_token(int next_rank, int color, int sent, int received) {
    if (size == 1) return; // No need for token passing in single-process case

    int token_data[3] = {color, sent, received};
    MPI_Send(token_data, 3, MPI_INT, next_rank, TAG_TOKEN, MPI_COMM_WORLD);
}

// Function to receive and process token
void process_token() {
    if (size == 1) return; // No token handling needed for one process

    int token_data[3];
    MPI_Status status;
    
    MPI_Recv(token_data, 3, MPI_INT, MPI_ANY_SOURCE, TAG_TOKEN, MPI_COMM_WORLD, &status);

    int color = token_data[0];
    int sent = token_data[1];
    int received = token_data[2];

    if (color == PINK) {
        // Synchronize message counters
        sent_chunks = sent;
        received_chunks = received;

        if (rank == 0 && sent_chunks == received_chunks) {
            token_color = RED;
            printf("Process 0: Switching to red token, safe to terminate.\n");
        } else {
            token_color = PINK;
        }
    } else if (color == RED) {
        printf("Process %d received red token, terminating.\n", rank);
        return;
    } else if (color == WHITE && sent == received) {
        if (rank == 0) {
            token_color = PINK;
            printf("Process 0: Switching to pink token to verify outstanding messages.\n");
        }
    }

    // Pass the token to the next process (handling last process correctly)
    int next_rank = (rank + 1) % size;
    if (size > 1) pass_token(next_rank, token_color, sent_chunks, received_chunks);
}

int main(int argc, char *argv[]) {
    MPI_Init(&argc, &argv);
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &size);

    if (size == 1) {
        // No token needed in single-process case
        do_work();
        printf("Process 0: Termination detected.\n");
        MPI_Finalize();
        return 0;
    }

    if (rank == 0) {
        token_color = BLACK;
        sent_chunks = local_work;
        pass_token(1, token_color, sent_chunks, received_chunks);
    }

    while (1) {
        do_work();
        process_token();
        if (token_color == RED) break;
    }

    MPI_Finalize();
    return 0;
}
