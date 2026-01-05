#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <netdb.h>

#define PORT 8080
#define BUFFER_SIZE 2048

int main(int argc, char *argv[]) {
    int sock = 0;
    struct sockaddr_in serv_addr;
    char buffer[BUFFER_SIZE] = {0};
    char *topic = "sistema"; // Topic por defecto

    if (argc > 1) {
        topic = argv[1];
    }

    if ((sock = socket(AF_INET, SOCK_STREAM, 0)) < 0) {
        printf("\n Error al crear el socket \n");
        return -1;
    }

    serv_addr.sin_family = AF_INET;
    serv_addr.sin_port = htons(PORT);

    char *target_host = getenv("BROKER_HOST");
    if (!target_host) target_host = "127.0.0.1";

    struct hostent *he;
    struct in_addr **addr_list;
    char ip_str[100];
    strcpy(ip_str, target_host);

    if ((he = gethostbyname(target_host)) != NULL) {
        addr_list = (struct in_addr **) he->h_addr_list;
        if (addr_list[0] != NULL) {
            strcpy(ip_str, inet_ntoa(*addr_list[0]));
        }
    }
    
    printf("Conectando al Broker %s (%s)...\n", target_host, ip_str);

    if (inet_pton(AF_INET, ip_str, &serv_addr.sin_addr) <= 0) {
        printf("\nError al convertir la direccion IP \n");
        return -1;
    }

    if (connect(sock, (struct sockaddr *)&serv_addr, sizeof(serv_addr)) < 0) {
        printf("\nError al conectar \n");
        return -1;
    }

    // Subscribe
    char subscribe_msg[100];
    snprintf(subscribe_msg, sizeof(subscribe_msg), "SUBSCRIBE %s", topic);
    send(sock, subscribe_msg, strlen(subscribe_msg), 0);
    printf("Suscrito a: %s\n", topic);

    while(1) {
        memset(buffer, 0, BUFFER_SIZE);
        int valread = read(sock, buffer, BUFFER_SIZE);
        if (valread > 0) {
            printf("Recibido: %s\n", buffer);
        } else {
             printf("Desconectado del servidor.\n");
             break;
        }
    }
    return 0;
}
