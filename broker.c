#include "broker.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <pthread.h>

#include <sys/stat.h>

message_t msg[MAX_CLIENTS];
int msg_count = 0;
pthread_mutex_t msg_mutex;
subscriber_t *subscribers_head = NULL;
pthread_mutex_t subscribers_mutex;

void load_messages() {
    FILE *file = fopen(LOG_FILE, "r");
    if (file) {
        while (fscanf(file, "%s %s %s %d %ld", msg[msg_count].topic, msg[msg_count].key, msg[msg_count].value, &msg[msg_count].partition, &msg[msg_count].timestamp) != EOF) {
            msg_count++;
            if (msg_count >= MAX_CLIENTS) break;
        }
        fclose(file);
        printf("Mensajes cargados: %d\n", msg_count);
    }
}

void save_message(message_t *m) {
    FILE *file = fopen(LOG_FILE, "a");
    if (file) {
        fprintf(file, "%s %s %s %d %ld\n", m->topic, m->key, m->value, m->partition, m->timestamp);
        fclose(file);
    }
}

void *cleanup_thread(void *arg) {
    while (1) {
        sleep(10); // Check every 10 seconds
        time_t now = time(NULL);
        pthread_mutex_lock(&msg_mutex);
        int new_count = 0;
        FILE *file = fopen(LOG_FILE, "w"); // Rewrite log
        
        for (int i = 0; i < msg_count; i++) {
            if (difftime(now, msg[i].timestamp) < RETENTION_PERIOD) {
                msg[new_count] = msg[i];
                if (file) fprintf(file, "%s %s %s %d %ld\n", msg[new_count].topic, msg[new_count].key, msg[new_count].value, msg[new_count].partition, msg[new_count].timestamp);
                new_count++;
            }
        }
        msg_count = new_count;
        if (file) fclose(file);
        pthread_mutex_unlock(&msg_mutex);
    }
    return NULL;
}

void initialize_broker() {
    int server_socket, new_socket;
    struct sockaddr_in server_addr;
    int addr_len = sizeof(server_addr);
    pthread_t thread_id, cleaner_id;
    pthread_mutex_init(&msg_mutex, NULL);
    pthread_mutex_init(&subscribers_mutex, NULL);

    load_messages();
    pthread_create(&cleaner_id, NULL, cleanup_thread, NULL);
    pthread_detach(cleaner_id);

    // Crear el socket del servidor
    if ((server_socket = socket(AF_INET, SOCK_STREAM, 0)) == 0) {
        perror("Creacion del socket fallida");
        exit(EXIT_FAILURE);
    }
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY;
    server_addr.sin_port = htons(PORT);
    // Enlazar el socket
    if (bind(server_socket, (struct sockaddr *)&server_addr, sizeof(server_addr)) < 0) {
        perror("Fallo en el bind");
        close(server_socket);
        exit(EXIT_FAILURE);
    }
    // Escuchar conexiones entrantes
    if (listen(server_socket, MAX_CLIENTS) < 0) {
        perror("Fallo en el listen");
        close(server_socket);
        exit(EXIT_FAILURE);
    }
    printf("Broker escuchando en el puerto %d\n", PORT);
    while (1)
    {
        if ((new_socket = accept(server_socket, (struct sockaddr *)&server_addr, (socklen_t*)&addr_len))<0) {
            perror("Fallo en el accept");
            continue;
        }
        int *client_socket = malloc(sizeof(int));
        *client_socket = new_socket;

        if (pthread_create(&thread_id, NULL, handle_client, (void *)client_socket) != 0) {
            perror("Fallo en la creacion del hilo");
            free(client_socket);
        }
        pthread_detach(thread_id); // Desvincular el hilo para que libere recursos al terminar
    }
    
}

void notify_subscribers(const char *topic, const char *value, const char *key);

unsigned long hash(const char *str) {
    unsigned long hash = 5381;
    int c;
    while ((c = *str++))
        hash = ((hash << 5) + hash) + c; /* hash * 33 + c */
    return hash;
}

void publish_message(const char *topic, const char *value, const char *key) {
    pthread_mutex_lock(&msg_mutex);
    if (msg_count < MAX_CLIENTS) {
        strncpy(msg[msg_count].topic, topic, MAX_TOPICS);
        strncpy(msg[msg_count].value, value, MAX_VALUE_LENGTH);
        strncpy(msg[msg_count].key, key, 50);
        msg[msg_count].timestamp = time(NULL);
        
        // Partition logic
        if (strlen(key) > 0) {
             msg[msg_count].partition = hash(key) % 3; // 3 Partitions for example
        } else {
             static int rr = 0;
             msg[msg_count].partition = rr++ % 3;
        }

        save_message(&msg[msg_count]);
        msg_count++;
        printf("Mensaje publicado: Topic: %s, Partition: %d, Value: %s\n", topic, msg[msg_count-1].partition, value);
    } else {
        printf("Broker lleno, no se puede publicar mas mensajes\n");
    }
    pthread_mutex_unlock(&msg_mutex);
    notify_subscribers(topic, value, key);
}

void notify_subscribers(const char *topic, const char *value, const char *key) {
    pthread_mutex_lock(&subscribers_mutex);
    subscriber_t *current = subscribers_head;
    char message_to_send[BUFFER_SIZE];
    snprintf(message_to_send, sizeof(message_to_send), "[%s] Valor:%s", topic, value);

    while (current != NULL) {
        // Check if the published topic starts with the subscribed topic (Prefix Match)
        if (strncmp(topic, current->topics, strlen(current->topics)) == 0) { 
            send(current->socket, message_to_send, strlen(message_to_send), 0);
        }
        current = current->next;
    }
    pthread_mutex_unlock(&subscribers_mutex);
}

void* handle_client(void *arg) {
    int client_socket = *((int *)arg);
    free(arg);
    char buffer[BUFFER_SIZE];
    char topic[MAX_TOPICS];
    char value[MAX_VALUE_LENGTH];
    char key[50];

    while (1) {
        memset(buffer, 0, BUFFER_SIZE);
        int bytes_read = recv(client_socket, buffer, BUFFER_SIZE - 1, 0);
        if (bytes_read <= 0) {
            printf("Cliente desconectado\n");
            close(client_socket);
            return NULL;
        }
        buffer[bytes_read] = '\0';

        if (strncmp(buffer, "PUBLISH", 7) == 0) {
            // Expected: PUBLISH topic key value
            // Allow empty key? "PUBLISH topic - value"?
            // Let's assume protocol is strict: PUBLISH topic key value
            // If key is missing, user might send "PUBLISH topic value", we need to detect.
            
            // Try 3 args
            int count = sscanf(buffer + 8, "%s %s %s", topic, key, value);
            if (count == 2) {
                // Should interpret as topic, value (no key) ?? 
                // But wait, sscanf "%s %s %s" with inputs "topic value" will fill topic and key, and return 2.
                // So key would be "value", and value empty.
                // Let's assume a dummy character '-' for no key if strict, or handle gracefully.
                // Better approach: Let's assume standard format: PUBLISH <TOPIC> <KEY> <VALUE>
                // If key is "-", utilize round robin.
                strcpy(value, key); // Fix the shifted read if it was just topic value? 
                // Wait, this is ambiguous without a separator or strict count.
                // I will implement "PUBLISH topic key value". If key is "-", it's empty.
            } 
            
            if (count == 3) {
                 if (strcmp(key, "-") == 0) key[0] = '\0';
                 publish_message(topic, value, key);
            } else {
                 // Fallback or error?
                 // Supporting "PUBLISH topic value" for backward compat if I wanted
                 // But I'll assume my producer sends strict format.
                 printf("Invalid PUBLISH format. Use: PUBLISH topic key value\n");
            }

        } else if (strncmp(buffer, "SUBSCRIBE", 9) == 0) {
            sscanf(buffer + 10, "%s", topic);
            subscriber_t *new_subscriber = malloc(sizeof(subscriber_t));
            new_subscriber->socket = client_socket;
            strncpy(new_subscriber->topics, topic, MAX_TOPICS);
            new_subscriber->next = NULL;

            pthread_mutex_lock(&subscribers_mutex);
            new_subscriber->next = subscribers_head;
            subscribers_head = new_subscriber;
            pthread_mutex_unlock(&subscribers_mutex);

            printf("Cliente suscrito al tema: %s\n", topic);
        }
    }
    close(client_socket);
    return NULL;
}

#ifdef STANDALONE
int main() {
    setbuf(stdout, NULL);
    initialize_broker();
    return 0;
}
#endif
