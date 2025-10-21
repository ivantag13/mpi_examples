#include <mpi.h>
#include <stdio.h>
#include <stdbool.h>

#define TAG_TOKEN 1
#define TAG_WORK 2

int rank, size;
int sent_chunks = 0, received_chunks = 0;
int local_work = 5;  // Simulated work
enum { WHITE, BLACK, RED } token_color = WHITE;

// Function to simulate work
void do_work() {
    for (int i = 0; i < local_work; i++) {
        printf("Process %d is working on unit %d\n", rank, i);
    }
    local_work = 0;  // Mark all work as done
}

// Function to pass the token along the ring
void pass_token(int next_rank, MPI_Comm comm) {
    int token_data[3] = {token_color, sent_chunks, received_chunks};
    MPI_Send(token_data, 3, MPI_INT, next_rank, TAG_TOKEN, comm);
}

// Function to process token and check for termination
void process_token(MPI_Comm comm) {
    int token_data[3];
    MPI_Status status;
    MPI_Recv(token_data, 3, MPI_INT, MPI_ANY_SOURCE, TAG_TOKEN, comm, &status);

    int color = token_data[0];
    int sent = token_data[1];
    int received = token_data[2];

    if (color == RED) {
        // If RED token is received, exit
        printf("Process %d: Received RED token, terminating.\n", rank);
        return;
    }

    // Update local counters from token
    sent_chunks = sent;
    received_chunks = received;

    if (rank == 0) {
        // Check for termination condition
        if (color == WHITE && sent_chunks == received_chunks) {
            printf("Process 0: Switching to RED token, terminating.\n");
            token_color = RED;
        } else {
            token_color = WHITE;  // Reset to WHITE
        }
    }

    // Pass the token to the next process
    int next_rank = (rank + 1) % size;
    pass_token(next_rank, comm);
}

int main(int argc, char *argv[]) {
    MPI_Init(&argc, &argv);
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &size);

    if (rank == 0) {
        // Processor 0 starts with the BLACK token
        token_color = BLACK;
        sent_chunks = local_work;
        pass_token(1, MPI_COMM_WORLD);
    }

    while (1) {
        do_work(); // Perform work
        received_chunks = sent_chunks; // No more incoming work

        // Process and pass the token
        process_token(MPI_COMM_WORLD);

        // If RED token is received, exit
        if (token_color == RED) break;
    }

    MPI_Finalize();
    return 0;
}
