// Device-ul IoT din tema 01, de data aceasta pe un ESP32-C3 Super Mini.
//
// Aceeași logică și același protocol ca device-simulator din tema 01, cu trei
// taskuri FreeRTOS în loc de trei thread-uri Java:
//
//   task periodic --(coada de alarme)--> task sporadic
//        |                                     |
//        +---- telemetry ---> MQTT <--- alarm -+
//                              |
//                          commands --> command_received() --(coada de comenzi)--> task aperiodic ---> status
//
// Gata implementate (nu trebuie modificate):
//   config.h         setările: Wi-Fi, broker, STUDENT, valorile inițiale; DEVICE_ID
//                    se citește din adresa MAC a plăcii
//   connection.h/cpp Wi-Fi, ora exactă (SNTP), clientul MQTT, mqtt_publish(), epoch_ms()
//
// Așa cum este, schița se conectează la Wi-Fi și la broker și afișează pe
// Serial comenzile primite. Taskurile le scrieți voi: TODO 0 ... TODO 3.
// Exemplele de pornire sunt în laboratorul 0 din rt-labs-esp32c3; vezi
// exemple/README.md din folderul temei.
//
// Placa: ESP32C3 Dev Module, USB CDC On Boot: Enabled. Serial Monitor: 115200 baud.

#include <ctype.h>
#include <errno.h>
#include <math.h>
#include <stdlib.h>
#include <string.h>

#include "config.h"
#include "connection.h"

const UBaseType_t kPeriodicPrio = 4;
const UBaseType_t kSporadicPrio = 3;
const UBaseType_t kAperiodicPrio = 2;
const uint32_t kStackBytes = 4096;
const UBaseType_t kAlarmQueueLength = 8;
const UBaseType_t kCommandQueueLength = 8;
const long kPeriodMinMs = 100;
const long kPeriodMaxMs = 3600000;

struct alarm_event {
    int64_t timestamp;
    uint32_t arrival_ms;
    float temperature;
    float threshold;
};

struct command {
    char text[COMMAND_MAX_LEN];
};

static SemaphoreHandle_t g_serial_mutex = NULL;
static QueueHandle_t g_alarm_queue = NULL;
static QueueHandle_t g_command_queue = NULL;
static volatile uint32_t g_period_ms = PERIOD_MS_INITIAL;
static volatile float g_threshold = THRESHOLD_INITIAL;
static uint32_t g_t0 = 0;

static void print_line(const char* line) {
    xSemaphoreTake(g_serial_mutex, portMAX_DELAY);
    Serial.print(line);
    xSemaphoreGive(g_serial_mutex);
}

// Temperatura cipului, în °C, de la senzorul intern al ESP32-C3.
// Este temperatura siliciului, nu a camerei: imediat după pornirea Wi-Fi-ului
// poate fi în jur de 50 °C, apoi scade în câteva minute spre 35-40 °C.
// Rezoluția este de aproximativ 1 °C. Ca să provocați alarme, puneți pragul
// cu SET_THRESHOLD cu un grad sub valoarea citită.
float read_temperature(void) {
    return temperatureRead();
}

// TODO 1: TASK PERIODIC, cu perioada T (inițial PERIOD_MS_INITIAL).
//   Fiecare job:
//   - citește temperatura: read_temperature()
//   - publică telemetria: mqtt_publish("telemetry", "deviceId;timestamp;temperatura")
//     (timestamp = epoch_ms(), tipărit cu %lld; temperatura cu "%.2f")
//   - dacă temperatura depășește pragul (inițial THRESHOLD_INITIAL), pune
//     un eveniment în coada de alarme, fără să se blocheze (timeout 0).
//     Taskul periodic NU tratează alarma: o tratează taskul sporadic.
//   Eliberările respectă grila r_k = r_0 + kT: folosiți așteptare absolută
//   (xTaskDelayUntil), nu relativă (delay, vTaskDelay), ca să nu apară derivă.
//   Perioada și pragul se schimbă prin comenzi (taskul aperiodic), deci sunt
//   variabile globale volatile, citite la fiecare job.
static void periodic_task(void* arg) {
    (void)arg;
    uint32_t job = 0;
    TickType_t last = xTaskGetTickCount();
    for (;;) {
        job = job + 1;
        float threshold = g_threshold;
        float temperature = read_temperature();
        int64_t timestamp = epoch_ms();

        char text[64];
        snprintf(text, sizeof(text), "%s;%lld;%.2f", DEVICE_ID, (long long)timestamp, temperature);
        mqtt_publish("telemetry", text);

        char line[128];
        snprintf(line, sizeof(line), "[periodic  t=%7lu ms] job %lu: %s\n", (unsigned long)(millis() - g_t0),
                 (unsigned long)job, text);
        print_line(line);

        if (temperature > threshold) {
            struct alarm_event event = {timestamp, millis(), temperature, threshold};
            if (xQueueSend(g_alarm_queue, &event, 0) != pdTRUE) {
                snprintf(line, sizeof(line), "[periodic  t=%7lu ms] coada de alarme plină, eveniment pierdut\n",
                         (unsigned long)(millis() - g_t0));
                print_line(line);
            }
        }

        xTaskDelayUntil(&last, pdMS_TO_TICKS(g_period_ms));
    }
}

// TODO 2: TASK SPORADIC, tratează alarmele de temperatură.
//   - așteaptă un eveniment din coada de alarme
//   - dacă de la ultima alarmă publicată au trecut mai puțin de
//     MIN_INTERARRIVAL_MS, respinge evenimentul (afișați un mesaj pe Serial)
//   - altfel publică: mqtt_publish("alarm", "deviceId;timestamp;temperatura;prag")
//   Pentru intervale folosiți un timp monoton, millis(), nu epoch_ms().
static void sporadic_task(void* arg) {
    (void)arg;
    bool published = false;
    uint32_t last_ms = 0;
    for (;;) {
        struct alarm_event event;
        xQueueReceive(g_alarm_queue, &event, portMAX_DELAY);

        char line[160];
        uint32_t since_last_ms = event.arrival_ms - last_ms;
        if (published && since_last_ms < MIN_INTERARRIVAL_MS) {
            snprintf(line, sizeof(line), "[sporadic  t=%7lu ms] alarmă respinsă: %.2f > %.2f, la %lu ms după ultima (minim %lu ms)\n",
                     (unsigned long)(millis() - g_t0), event.temperature, event.threshold,
                     (unsigned long)since_last_ms, (unsigned long)MIN_INTERARRIVAL_MS);
            print_line(line);
            continue;
        }
        published = true;
        last_ms = event.arrival_ms;

        char text[80];
        snprintf(text, sizeof(text), "%s;%lld;%.2f;%.2f", DEVICE_ID, (long long)event.timestamp, event.temperature,
                 event.threshold);
        mqtt_publish("alarm", text);

        snprintf(line, sizeof(line), "[sporadic  t=%7lu ms] alarmă publicată: %s\n", (unsigned long)(millis() - g_t0),
                 text);
        print_line(line);
    }
}

// TODO 3: TASK APERIODIC, execută comenzile primite de la business service.
//   Comenzile ajung în command_received() (mai jos), care le pune în coada de
//   comenzi; fiecare comandă eliberează un job al taskului:
//     SET_INTERVAL <ms>       schimbă perioada T a taskului periodic
//     SET_THRESHOLD <valoare> schimbă pragul de alarmă
//     RESET                   readuce perioada și pragul la valorile inițiale
//     STATUS                  raportează perioada și pragul curente
//   După fiecare comandă publică o confirmare:
//     mqtt_publish("status", "deviceId;timestamp;OK SET_INTERVAL 1000")
//   O comandă necunoscută sau un parametru invalid nu oprește taskul: se
//   publică "ERROR <motiv>".
static void execute_command(char* text, char* reply, size_t size) {
    const char* separators = " \t\r\n";
    char* save = NULL;
    char* name = strtok_r(text, separators, &save);
    if (name == NULL) {
        snprintf(reply, size, "ERROR empty command");
        return;
    }
    for (char* p = name; *p != '\0'; p++) {
        *p = (char)toupper((unsigned char)*p);
    }
    char* param = strtok_r(NULL, separators, &save);
    char* extra = strtok_r(NULL, separators, &save);

    if (strcmp(name, "SET_INTERVAL") == 0) {
        if (param == NULL || extra != NULL) {
            snprintf(reply, size, "ERROR %s needs 1 parameter", name);
            return;
        }
        char* end = NULL;
        errno = 0;
        long value = strtol(param, &end, 10);
        if (errno != 0 || end == param || *end != '\0') {
            snprintf(reply, size, "ERROR invalid number: %s", param);
            return;
        }
        if (value < kPeriodMinMs || value > kPeriodMaxMs) {
            snprintf(reply, size, "ERROR %s value must be between %ld and %ld", name, kPeriodMinMs, kPeriodMaxMs);
            return;
        }
        g_period_ms = (uint32_t)value;
        snprintf(reply, size, "OK %s %lu", name, (unsigned long)value);
    } else if (strcmp(name, "SET_THRESHOLD") == 0) {
        if (param == NULL || extra != NULL) {
            snprintf(reply, size, "ERROR %s needs 1 parameter", name);
            return;
        }
        char* end = NULL;
        errno = 0;
        float value = strtof(param, &end);
        if (errno != 0 || end == param || *end != '\0') {
            snprintf(reply, size, "ERROR invalid number: %s", param);
            return;
        }
        if (!isfinite(value)) {
            snprintf(reply, size, "ERROR %s value must be a finite number", name);
            return;
        }
        g_threshold = value;
        snprintf(reply, size, "OK %s %.2f", name, value);
    } else if (strcmp(name, "RESET") == 0) {
        if (param != NULL) {
            snprintf(reply, size, "ERROR %s takes no parameters", name);
            return;
        }
        g_period_ms = PERIOD_MS_INITIAL;
        g_threshold = THRESHOLD_INITIAL;
        snprintf(reply, size, "OK %s period=%lu threshold=%.2f", name, (unsigned long)PERIOD_MS_INITIAL,
                 THRESHOLD_INITIAL);
    } else if (strcmp(name, "STATUS") == 0) {
        if (param != NULL) {
            snprintf(reply, size, "ERROR %s takes no parameters", name);
            return;
        }
        snprintf(reply, size, "OK %s period=%lu threshold=%.2f", name, (unsigned long)g_period_ms, g_threshold);
    } else {
        snprintf(reply, size, "ERROR unknown command: %s", name);
    }
}

static void aperiodic_task(void* arg) {
    (void)arg;
    for (;;) {
        struct command cmd;
        xQueueReceive(g_command_queue, &cmd, portMAX_DELAY);
        cmd.text[COMMAND_MAX_LEN - 1] = '\0';

        char reply[112];
        execute_command(cmd.text, reply, sizeof(reply));

        char text[160];
        snprintf(text, sizeof(text), "%s;%lld;%s", DEVICE_ID, (long long)epoch_ms(), reply);
        mqtt_publish("status", text);

        char line[224];
        snprintf(line, sizeof(line), "[aperiodic t=%7lu ms] status publicat: %s\n", (unsigned long)(millis() - g_t0),
                 text);
        print_line(line);
    }
}

// Apelată de clientul MQTT pentru fiecare comandă primită (vezi connection.h).
void command_received(const char* text) {
    char line[128];
    snprintf(line, sizeof(line), "[mqtt] comandă primită: %s\n", text);
    print_line(line);
    // TODO 3: puneți comanda în coada de comenzi, fără să vă blocați
    //   (timeout 0). text este valid doar în timpul acestui apel: elementul
    //   cozii trebuie să conțină textul însuși (de exemplu un struct cu
    //   char text[COMMAND_MAX_LEN]), nu un pointer.
    struct command cmd;
    strncpy(cmd.text, text, sizeof(cmd.text) - 1);
    cmd.text[sizeof(cmd.text) - 1] = '\0';
    if (xQueueSend(g_command_queue, &cmd, 0) != pdTRUE) {
        print_line("[mqtt] coada de comenzi plină, comandă pierdută\n");
    }
}

void setup() {
    Serial.begin(115200);
    // Fără așteptare la scriere: cu placa la USB, dar fără Serial Monitor deschis,
    // fiecare Serial.printf() ar aștepta până la 2 s să fie citit și ar întârzia
    // taskul care scrie. Așa, textul pe care nu-l citește nimeni se pierde.
    Serial.setTxTimeoutMs(0);
    uint32_t t = millis();
    while (!Serial && millis() - t < 3000) delay(10);  // așteptăm Serial Monitor, cel mult 3 s
    delay(200);
    Serial.println();
    Serial.printf("=== tema 02: STUDENT %s, DEVICE_ID %s ===\n", STUDENT, DEVICE_ID);

    wifi_connect();
    time_sync();

    // TODO 0 (a): creați cele două cozi (xQueueCreate): coada de alarme și
    //   coada de comenzi. Înainte de mqtt_start(): de acolo încolo pot sosi
    //   comenzi, iar command_received() le pune în coada de comenzi.
    g_serial_mutex = xSemaphoreCreateMutex();
    g_alarm_queue = xQueueCreate(kAlarmQueueLength, sizeof(struct alarm_event));
    g_command_queue = xQueueCreate(kCommandQueueLength, sizeof(struct command));

    mqtt_start();

    // TODO 0 (b): porniți cele trei taskuri (xTaskCreate). După mqtt_start(),
    //   ca primele mesaje publicate să nu se piardă. Alegeți prioritățile
    //   între 2 și 19: peste loopTask (1), sub taskurile sistemului pentru
    //   evenimente și Wi-Fi (20, 23). Stiva, în octeți: cel puțin 4096.
    Serial.printf("taskuri: periodic (prioritate %u), sporadic (%u), aperiodic (%u)\n", (unsigned)kPeriodicPrio,
                  (unsigned)kSporadicPrio, (unsigned)kAperiodicPrio);
    g_t0 = millis();
    xTaskCreate(periodic_task, "periodic", kStackBytes, NULL, kPeriodicPrio, NULL);
    xTaskCreate(sporadic_task, "sporadic", kStackBytes, NULL, kSporadicPrio, NULL);
    xTaskCreate(aperiodic_task, "aperiodic", kStackBytes, NULL, kAperiodicPrio, NULL);
}

void loop() {
    // Totul se face în taskuri: loop() nu are nimic de făcut.
    delay(1000);
}
