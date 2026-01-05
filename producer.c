#include "producer.h"
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <pthread.h>
#include <sys/wait.h>
#include <stdio.h>

#include <time.h>
#include <sys/sysinfo.h>
#include <sys/statvfs.h>
#include <netdb.h>

void start_producer(int port) {
    (void)port;
}

long get_memory_usage() {
    struct sysinfo si;
    if (sysinfo(&si) == 0) {
        return (si.totalram - si.freeram) / 1024; // KB
    }
    return -1;
}

long get_disk_usage() {
    struct statvfs stat;
    if (statvfs("/", &stat) == 0) {
        return (stat.f_blocks - stat.f_bfree) * stat.f_frsize / 1024; // KB
    }
    return -1;
}

void *send_messages(void *arg) {
    producer_config_t *config = (producer_config_t *)arg;
    int producer_id = config->producer_id;
    int gateway_port = config->gateway_port;
    free(config);

    int gateway_socket;
    struct sockaddr_in gateway_addr;
    char buffer[PRODUCER_BUFFER_SIZE];
    srand(time(NULL) + producer_id); 

    char *target_host = getenv("TARGET_HOST");
    if (!target_host) target_host = "127.0.0.1";
    
    char ip_str[100];
    strcpy(ip_str, target_host);
    
    struct hostent *he;
    if ((he = gethostbyname(target_host)) != NULL) {
         if (he->h_addr_list[0] != NULL) {
             strcpy(ip_str, inet_ntoa(*(struct in_addr*)he->h_addr_list[0]));
         }
    }

    printf("Producer %d iniciado, target: %s (%s):%d\n", producer_id, target_host, ip_str, gateway_port);

    // Conectar al broker
    while (1) {
        gateway_socket = socket(AF_INET, SOCK_STREAM, 0);
        if (gateway_socket < 0) {
            perror("Error creando socket");
            sleep(2);
            continue;
        }

        gateway_addr.sin_family = AF_INET;
        gateway_addr.sin_port = htons(gateway_port);
        inet_pton(AF_INET, ip_str, &gateway_addr.sin_addr);

        if (connect(gateway_socket, (struct sockaddr *)&gateway_addr, sizeof(gateway_addr)) < 0) {
            printf("Producer %d: esperando al Broker en %s:%d...\n", producer_id, ip_str, gateway_port);
            close(gateway_socket);
            sleep(2);
            continue;
        }

        printf("Producer %d: conectado al Broker\n", producer_id);
        break;
    }

    while (1) {
        long mem = get_memory_usage();
        char key[20];
        
        // Key assignment for testing partitioning
        if (rand() % 2 == 0) {
             sprintf(key, "part_A");
        } else {
             sprintf(key, "-"); // Round Robin trigger
        }

        snprintf(buffer, sizeof(buffer), "PUBLISH sistema/monitoreo/memoria %s %ldKB", key, mem);
        
        if (send(gateway_socket, buffer, strlen(buffer), 0) < 0) {
            printf("Producer %d: Error enviando memoria, reconectando...\n", producer_id);
            close(gateway_socket);
            exit(1); 
        }
        printf("Producer %d TX: %s\n", producer_id, buffer);
        sleep(5);

        long disk = get_disk_usage();
        snprintf(buffer, sizeof(buffer), "PUBLISH sistema/monitoreo/disco %s %ldKB", key, disk);
        
        if (send(gateway_socket, buffer, strlen(buffer), 0) < 0) {
            printf("Producer %d: Error enviando disco, reconectando...\n", producer_id);
            close(gateway_socket);
             exit(1);
        }
        printf("Producer %d TX: %s\n", producer_id, buffer);
        sleep(5);
    }

    close(gateway_socket);
    return NULL;
}

#ifdef STANDALONE
int main(int argc, char *argv[]) {
    setbuf(stdout, NULL);
    if (argc < 2) {
        fprintf(stderr, "Uso: %s <puerto>\n", argv[0]);
        exit(EXIT_FAILURE);
    }
    int port = atoi(argv[1]);
    
    producer_config_t *config = malloc(sizeof(producer_config_t));
    config->producer_id = 1;
    config->gateway_port = port;
    
    send_messages(config);
    return 0;
}
#endif
