#include "l8_common.h"
#include <ctype.h>
#include <string.h>
#include <stdlib.h>
#include <stdio.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <pthread.h>
#include <unistd.h>

#define MAX_MSG_LEN         256
#define MAX_NAME_LEN        32
#define MAX_CONTENTS_LEN    64
#define MAX_RECIPIENTS      5
#define MAX_MESSAGES        20
#define COURIER_COUNT       3
#define COURIER_DELAY_MS    500
#define MAX_DISPATCH_QUEUE  20

volatile sig_atomic_t isRunning = 1;

// ---------------- STRUKTURY DANYCH ----------------

// Paczka w skrzynce
typedef struct parcel {
    int priority;
    char sender[MAX_NAME_LEN + 1];
    char contents[MAX_CONTENTS_LEN + 1];
    struct parcel *next;
} parcel_t;

// Czarodziej (Węzeł listy)
typedef struct wizard {
    char name[MAX_NAME_LEN + 1];
    struct sockaddr_in addr;
    int has_addr;
    parcel_t *mailbox_head;
    int mailbox_count;
    pthread_mutex_t mailbox_mutex; // ZAMEK PRYWATNY SKRZYNKI
    struct wizard *next;
} wizard_t;

// Zadanie w kolejce dispatch (surowy string + info kto to wysłał)
typedef struct {
    char raw_datagram[MAX_MSG_LEN + 1];
    char sender_name[MAX_NAME_LEN + 1];
} dispatch_task_t;

// Struktura współdzielona z wątkami (zamiast zmiennych globalnych)
typedef struct {
    dispatch_task_t queue[MAX_DISPATCH_QUEUE];
    int front;
    int rear;
    int count;
    pthread_mutex_t queue_mutex;
    pthread_cond_t queue_cond;

    wizard_t *wizard_list_head;
    pthread_mutex_t list_mutex; // ZAMEK GLOBALNY LISTY
} server_data_t;

// ---------------- FUNKCJE POMOCNICZE ----------------

int is_valid_name(const char *name) {
    if (strlen(name) == 0) return 0;
    for (int i = 0; name[i] != '\0'; i++) {
        if (!isalnum(name[i]) && name[i] != '_') return 0;
    }
    return 1;
}

int is_same_addr(struct sockaddr_in *a, struct sockaddr_in *b) {
    return (a->sin_addr.s_addr == b->sin_addr.s_addr && a->sin_port == b->sin_port);
}

// UWAGA: Funkcje szukające zakładają, że list_mutex JEST ZAMKNIĘTY przez wywołującego!
wizard_t* find_wizard_by_addr(server_data_t *data, struct sockaddr_in *addr) {
    for (wizard_t *curr = data->wizard_list_head; curr; curr = curr->next) {
        if (curr->has_addr && is_same_addr(&curr->addr, addr)) return curr;
    }
    return NULL;
}

wizard_t* find_wizard_by_name(server_data_t *data, const char *name) {
    for (wizard_t *curr = data->wizard_list_head; curr; curr = curr->next) {
        if (strcmp(curr->name, name) == 0) return curr;
    }
    return NULL;
}

wizard_t* create_wizard(server_data_t *data, const char *name, struct sockaddr_in *addr) {
    wizard_t *w = malloc(sizeof(wizard_t));
    strncpy(w->name, name, MAX_NAME_LEN);
    w->name[MAX_NAME_LEN] = '\0';

    if (addr != NULL) {
        w->addr = *addr;
        w->has_addr = 1;
    } else w->has_addr = 0;

    w->mailbox_head = NULL;
    w->mailbox_count = 0;
    pthread_mutex_init(&w->mailbox_mutex, NULL); // Inicjalizacja prywatnego zamka

    w->next = data->wizard_list_head;
    data->wizard_list_head = w;
    return w;
}

// Zakłada, że mailbox_mutex wywołujący ma zamknięty!
void insert_parcel(wizard_t *w, int priority, const char *sender, const char *contents) {
    parcel_t *p = malloc(sizeof(parcel_t));
    p->priority = priority;
    strncpy(p->sender, sender, MAX_NAME_LEN); p->sender[MAX_NAME_LEN] = '\0';
    strncpy(p->contents, contents, MAX_CONTENTS_LEN); p->contents[MAX_CONTENTS_LEN] = '\0';
    p->next = NULL;

    if (w->mailbox_head == NULL || priority < w->mailbox_head->priority) {
        p->next = w->mailbox_head;
        w->mailbox_head = p;
    } else {
        parcel_t *curr = w->mailbox_head;
        while (curr->next != NULL && curr->next->priority <= priority) {
            curr = curr->next;
        }
        p->next = curr->next;
        curr->next = p;
    }
    w->mailbox_count++;
}

void usage(char* name) {
    printf("Usage: %s <port>\n", name);
    exit(EXIT_FAILURE);
}

// ---------------- KURIERZY (KONSUMENCI) ----------------

void* thread_work(void* arg) {
    server_data_t *data = (server_data_t*)arg;
    dispatch_task_t local_task;

    while (isRunning) {
        // 1. Zdejmowanie z kolejki (Mutex Kolejki)
        pthread_mutex_lock(&data->queue_mutex);
        while (data->count == 0 && isRunning) {
            pthread_cond_wait(&data->queue_cond, &data->queue_mutex);
        }
        if (!isRunning) {
            pthread_mutex_unlock(&data->queue_mutex);
            break;
        }

        local_task = data->queue[data->front];
        data->front = (data->front + 1) % MAX_DISPATCH_QUEUE;
        data->count--;
        pthread_mutex_unlock(&data->queue_mutex);

        // 2. Parsowanie brudnego datagramu (Bezpiecznie poza sekcją krytyczną!)
        char *saveptr;
        char *type = strtok_r(local_task.raw_datagram, ";\n", &saveptr); // Tu zawsze będzie "SEND"
        char *prio_str = strtok_r(NULL, ";\n", &saveptr);
        char *contents = strtok_r(NULL, ";\n", &saveptr);

        if (!prio_str || !contents) { printf("[ERROR] Malformed SEND message.\n"); continue; }

        int priority = atoi(prio_str);
        if (priority < 1 || priority > 5) { printf("[ERROR] Priority must be between 1 and 5.\n"); continue; }
        if (strlen(contents) > MAX_CONTENTS_LEN) { printf("[ERROR] Malformed SEND message.\n"); continue; }

        char *recipients[MAX_RECIPIENTS + 1];
        int r_count = 0;
        char *r;
        while ((r = strtok_r(NULL, ";\n", &saveptr)) != NULL) {
            recipients[r_count++] = r;
            if (r_count > MAX_RECIPIENTS) break;
        }
        if (r_count == 0 || r_count > MAX_RECIPIENTS) { printf("[ERROR] Invalid recipients.\n"); continue; }

        int names_ok = 1;
        for (int i = 0; i < r_count; i++) {
            if (!is_valid_name(recipients[i])) { names_ok = 0; break; }
        }
        if (!names_ok) continue;

        // 3. Symulacja lotu kuriera
        usleep(COURIER_DELAY_MS * 1000);

        // 4. Dostarczanie do skrzynek (Zabawa Mutexami)
        for (int i = 0; i < r_count; i++) {
            pthread_mutex_lock(&data->list_mutex); // Zamykamy listę
            wizard_t *rw = find_wizard_by_name(data, recipients[i]);
            if (!rw) {
                rw = create_wizard(data, recipients[i], NULL);
            }

            pthread_mutex_lock(&rw->mailbox_mutex); // Blokujemy skrzynkę
            pthread_mutex_unlock(&data->list_mutex); // Bezpiecznie puszczamy listę (inny wątek może szukać!)

            insert_parcel(rw, priority, local_task.sender_name, contents);

            pthread_mutex_unlock(&rw->mailbox_mutex); // Puszczamy skrzynkę

            // Drukujemy bez trzymania jakiegokolwiek zamka
            printf("[Courier] Delivered to %s's mailbox: %s (priority %d, from %s)\n",
                   recipients[i], contents, priority, local_task.sender_name);
        }
    }
    return NULL;
}

// ---------------- GŁÓWNY WĄTEK (PRODUCENT) ----------------

void doServer(int fd, server_data_t *data) {
    struct sockaddr_in client_addr;
    socklen_t addrlen = sizeof(client_addr);
    char buf[1024];
    char buf_copy[1024];
    int valid_messages = 0;

    printf("Arcane Sorting Chamber otwarta. Generuję %d kurierów...\n", COURIER_COUNT);

    while (isRunning && valid_messages < MAX_MESSAGES) {
        int recv_len = recvfrom(fd, buf, sizeof(buf) - 1, 0, (struct sockaddr*)&client_addr, &addrlen);
        if (recv_len < 0) {
            if (errno == EINTR) break;
            ERR("recvfrom");
        }

        if (recv_len > MAX_MSG_LEN) {
            printf("[ERROR] Datagram exceeds MAX_MSG_LEN, discarded.\n");
            continue;
        }

        buf[recv_len] = '\0';
        strcpy(buf_copy, buf); // Zachowujemy nienaruszony datagram dla Kuriera!

        // Wstępne badanie typu
        char *saveptr;
        char *type = strtok_r(buf, ";\n", &saveptr);
        if (type == NULL) continue;

        // ================= KOMENDA: REG =================
        if (strcmp(type, "REG") == 0) {
            char *name = strtok_r(NULL, ";\n", &saveptr);
            if (!name || strlen(name) > MAX_NAME_LEN || !is_valid_name(name)) {
                printf("[ERROR] Invalid wizard name.\n"); continue;
            }

            pthread_mutex_lock(&data->list_mutex);
            wizard_t *w = find_wizard_by_name(data, name);
            if (!w) {
                create_wizard(data, name, &client_addr);
            } else {
                w->addr = client_addr;
                w->has_addr = 1;
            }
            pthread_mutex_unlock(&data->list_mutex);

            printf("[REG] Welcome to the Chamber, %s!\n", name);
            valid_messages++;
        }

        // ================= KOMENDA: SEND =================
        else if (strcmp(type, "SEND") == 0) {
            pthread_mutex_lock(&data->list_mutex);
            wizard_t *sender_w = find_wizard_by_addr(data, &client_addr);
            pthread_mutex_unlock(&data->list_mutex);

            if (sender_w == NULL) {
                printf("[ERROR] Unregistered address, message discarded.\n");
                continue;
            }

            // Przekazanie surowego datagramu kurierom (wątek główny nie parsuje paczki!)
            pthread_mutex_lock(&data->queue_mutex);
            if (data->count >= MAX_DISPATCH_QUEUE) {
                printf("[ERROR] Dispatch queue full — parcel dropped!\n");
            } else {
                dispatch_task_t *task = &data->queue[data->rear];
                strcpy(task->raw_datagram, buf_copy);
                strcpy(task->sender_name, sender_w->name);

                data->rear = (data->rear + 1) % MAX_DISPATCH_QUEUE;
                data->count++;
                pthread_cond_signal(&data->queue_cond);
            }
            pthread_mutex_unlock(&data->queue_mutex);

            valid_messages++;
        }

        // ================= KOMENDA: FETCH =================
        else if (strcmp(type, "FETCH") == 0) {
            pthread_mutex_lock(&data->list_mutex);
            wizard_t *w = find_wizard_by_addr(data, &client_addr);
            if (!w) {
                pthread_mutex_unlock(&data->list_mutex);
                printf("[ERROR] No mailbox for this address.\n");
                continue;
            }

            pthread_mutex_lock(&w->mailbox_mutex); // Zamykamy jego skrzynkę
            pthread_mutex_unlock(&data->list_mutex); // Listę można puścić

            if (w->mailbox_head == NULL) {
                printf("[ERROR] %s's mailbox is empty.\n", w->name);
                pthread_mutex_unlock(&w->mailbox_mutex);
                continue;
            }

            parcel_t *p = w->mailbox_head;
            w->mailbox_head = p->next;
            w->mailbox_count--;
            pthread_mutex_unlock(&w->mailbox_mutex); // Puszczamy skrzynkę

            printf("[FETCH] %s collects: %s (from %s, priority %d)\n", w->name, p->contents, p->sender, p->priority);
            free(p);
            valid_messages++;
        }

        // ================= KOMENDA: STATUS =================
        else if (strcmp(type, "STATUS") == 0) {
            pthread_mutex_lock(&data->list_mutex);
            wizard_t *w = find_wizard_by_addr(data, &client_addr);
            if (!w) {
                pthread_mutex_unlock(&data->list_mutex);
                printf("[ERROR] Unregistered address, message discarded.\n");
                continue;
            }

            pthread_mutex_lock(&w->mailbox_mutex);
            int count = w->mailbox_count;
            pthread_mutex_unlock(&w->mailbox_mutex);
            pthread_mutex_unlock(&data->list_mutex);

            printf("[STATUS] %s has %d parcel(s) waiting\n", w->name, count);
            valid_messages++;
        }

        // ================= KOMENDA: QUIT =================
        else if (strcmp(type, "QUIT") == 0) {
            pthread_mutex_lock(&data->list_mutex);
            wizard_t *w = find_wizard_by_addr(data, &client_addr);
            if (!w) {
                pthread_mutex_unlock(&data->list_mutex);
                printf("[ERROR] Unregistered address, message discarded.\n");
                continue;
            }

            // Odepnij z listy globalnej
            if (data->wizard_list_head == w) {
                data->wizard_list_head = w->next;
            } else {
                wizard_t *prev = data->wizard_list_head;
                while (prev->next != NULL && prev->next != w) prev = prev->next;
                if (prev->next == w) prev->next = w->next;
            }

            pthread_mutex_lock(&w->mailbox_mutex);
            pthread_mutex_unlock(&data->list_mutex); // Lista puszczona

            printf("[QUIT] %s has left the Chamber.\n", w->name);

            // Sprzątanie po magu
            parcel_t *curr = w->mailbox_head;
            while (curr != NULL) {
                parcel_t *tmp = curr;
                curr = curr->next;
                free(tmp);
            }
            pthread_mutex_unlock(&w->mailbox_mutex);
            pthread_mutex_destroy(&w->mailbox_mutex);
            free(w);
            valid_messages++;
        }
    }
}


int main(int argc, char** argv) {
    if (argc != 2) usage(argv[0]);

    server_data_t data;
    memset(&data, 0, sizeof(server_data_t));
    pthread_mutex_init(&data.queue_mutex, NULL);
    pthread_cond_init(&data.queue_cond, NULL);
    pthread_mutex_init(&data.list_mutex, NULL);

    int fd = bind_inet_socket(atoi(argv[1]), SOCK_DGRAM, 0);
    if (fd < 0) ERR("bind_inet_socket");

    pthread_t threads[COURIER_COUNT];
    for (int i = 0; i < COURIER_COUNT; i++) {
        pthread_create(&threads[i], NULL, thread_work, &data);
    }

    doServer(fd, &data);

    // Kaskadowe wyłączanie i sprzątanie po dobiciu do 20 wiadomości
    isRunning = 0;
    pthread_mutex_lock(&data.queue_mutex);
    pthread_cond_broadcast(&data.queue_cond);
    pthread_mutex_unlock(&data.queue_mutex);

    for (int i = 0; i < COURIER_COUNT; i++) {
        pthread_join(threads[i], NULL);
    }

    // Sprzątanie reszty magów
    wizard_t *curr = data.wizard_list_head;
    while (curr) {
        wizard_t *tmp = curr;
        parcel_t *p = curr->mailbox_head;
        while (p) {
            parcel_t *ptmp = p;
            p = p->next;
            free(ptmp);
        }
        curr = curr->next;
        pthread_mutex_destroy(&tmp->mailbox_mutex);
        free(tmp);
    }

    pthread_mutex_destroy(&data.queue_mutex);
    pthread_cond_destroy(&data.queue_cond);
    pthread_mutex_destroy(&data.list_mutex);
    close(fd);

    return EXIT_SUCCESS;
}