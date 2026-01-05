#ifndef PRODUCER_H
#define PRODUCER_H

#define PRODUCER_BUFFER_SIZE 4096
#define MAX_TOPICS 50
#define MAX_VALUE_LENGTH 50
#define MAX_CLIENTS 100

typedef struct {
    int producer_id;
    int gateway_port;
} producer_config_t;

void start_producer(int port);
void *send_messages(void *arg);

#endif // PRODUCER_H