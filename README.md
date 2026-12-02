# Практична робота № 7
 
Тема: реалізація міжсервісної взаємодії за протоколом gRPC.
 
Опис: внутрішній мікросервіс обробки медіафайлів (Media Processing Service) на Go. Взаємодія з ним відбувається виключно за gRPC: сервіс реєструє завдання (Unary RPC), повертає їхній статус (Unary RPC) та в реальному часі стрімить прогрес обробки клієнту (Server Streaming RPC). Сама обробка медіафайлу імітується покроковою зміною станів за таймером. Для перевірки є консольний Go-клієнт та `grpcurl`.
 
## Встановлення та запуск
 
```bash
git clone https://github.com/dorpinet/lab7_go.git
cd lab7_go
go mod download
go run ./cmd/server
```
 
Сервер слухає TCP-порт `:50051`.
 
Клієнт запускається в іншому терміналі:
 
```bash
go run ./cmd/client
```
 
Вимоги: Go 1.22 або новіша версія (у `go.mod` вказано `go 1.27.3`), `protoc` із плагінами `protoc-gen-go` та `protoc-gen-go-grpc` (потрібні лише для повторної кодогенерації), `grpcurl` для ручного тестування.
 
Перевірка через grpcurl (PowerShell):
 
```bash
'{"client_id":"svc-1","filename":"input.mov","target_format":"MEDIA_FORMAT_MP4","quality_level":80}' | grpcurl -plaintext -import-path . -proto proto/media.proto -d '@' localhost:50051 media.MediaService/SubmitJob
 
'{"job_id":"<id із попередньої відповіді>"}' | grpcurl -plaintext -import-path . -proto proto/media.proto -d '@' localhost:50051 media.MediaService/GetJobStatus
```
 
## Як створено проєкт
 
```bash
mkdir lab7_go
cd lab7_go
go mod init media-service
go get google.golang.org/grpc
go get github.com/google/uuid
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
```
 
Перевірка інструментів кодогенерації (`protoc` 35.0, `protoc-gen-go` v1.36.12, `protoc-gen-go-grpc` v1.6.2):
 
![Встановлення protoc та плагінів](screenshots/Screenshot%202026-12-02%20195944.png)
 
Кодогенерація контракту:
 
```bash
protoc --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative proto/media.proto
```
 
## Структура
 
```
lab7_go/
├── go.mod
├── go.sum
├── cmd/
│   ├── server/
│   │   ├── main.go
│   │   └── track.go
│   └── client/
│       └── main.go
├── proto/
│   ├── media.proto
│   ├── media.pb.go
│   └── media_grpc.pb.go
└── screenshots/
```
 
| Файл | Призначення |
|---|---|
| proto/media.proto | контракт Protobuf: enum, повідомлення та сервіс `MediaService` |
| proto/media.pb.go, proto/media_grpc.pb.go | згенерований код (структури, серверний інтерфейс, клієнтський стаб) |
| cmd/server/main.go | gRPC-сервер, сховище завдань у пам'яті, методи `SubmitJob` та `GetJobStatus` |
| cmd/server/track.go | потоковий метод `TrackProgress` (Server Streaming) |
| cmd/client/main.go | консольний клієнт: створення завдання, підписка на потік, фінальна перевірка статусу |
 
## RPC-методи
 
| Метод | Тип | Запит | Відповідь | Коди помилок |
|---|---|---|---|---|
| SubmitJob | Unary | ProcessMediaRequest | JobResponse | OK, InvalidArgument |
| GetJobStatus | Unary | GetJobStatusRequest | JobStatusResponse | OK, NotFound |
| TrackProgress | Server Streaming | GetJobStatusRequest | stream ProgressUpdate | OK, NotFound, Canceled |
 
## Реалізація
 
**Рівень 1 (Unary RPC):**
- ініціалізовано модуль `media-service`;
- у `proto/media.proto` (proto3) описано enum `MediaFormat` (UNSPECIFIED, PNG, JPEG, WEBP, MP4), повідомлення `ProcessMediaRequest`, `JobResponse`, `GetJobStatusRequest`, `JobStatusResponse` та сервіс `MediaService` з методами `SubmitJob` і `GetJobStatus`;
- код згенеровано через `protoc` із плагінами `protoc-gen-go` та `protoc-gen-go-grpc`;
- сервер відкриває порт `:50051` через `net.Listen("tcp", ":50051")` і реєструє структуру `server`, яка вбудовує `pb.UnimplementedMediaServiceServer`;
- завдання зберігаються в `map[string]*job`, доступ до якої захищено `sync.RWMutex` (читання через `RLock` у `getJob`, запис через `Lock` у `SubmitJob` та `updateJob`);
- `SubmitJob` валідує запит (`client_id` і `filename` не порожні, `target_format` вказано, `quality_level` у межах 1–100, інакше `codes.InvalidArgument`), генерує UUID через `uuid.NewString()`, зберігає завдання зі статусом `QUEUED` і повертає `JobResponse`;
- `GetJobStatus` шукає завдання за `job_id`, а якщо його немає, повертає `status.Errorf(codes.NotFound, ...)`.
![SubmitJob через grpcurl](screenshots/Screenshot%202026-12-02%20202330.png)
 
![GetJobStatus через grpcurl](screenshots/Screenshot%202026-12-02%20202418.png)
 
Запит з неіснуючим `job_id` повертає стандартну gRPC-помилку `NotFound`:
 
![GetJobStatus, помилка NotFound](screenshots/Screenshot%202026-12-02%20202429.png)
 
**Рівень 2 (Server Streaming + клієнт):**
- до контракту додано повідомлення `ProgressUpdate` (`job_id`, `current_stage`, `progress_percent`, `is_completed`) та метод `rpc TrackProgress(GetJobStatusRequest) returns (stream ProgressUpdate)`, після чого код перегенеровано;
- `TrackProgress` спочатку перевіряє, що завдання існує (інакше `codes.NotFound`), і переводить його в статус `PROCESSING`;
- обробку імітовано циклом по стадіях: 25% «reading headers», 50% «transcoding media stream», 75% «optimizing size», 100% «process completed successfully»; пауза між стадіями задається через `time.After(300 * time.Millisecond)`;
- на кожному кроці оновлюється прогрес у пам'яті, а при 100% статус змінюється на `COMPLETED` і записується `completed_at`; оновлення надсилається клієнту через `stream.Send()`;
- у `select` слухається `stream.Context().Done()`: якщо клієнт розірвав з'єднання, обробка негайно зупиняється з `codes.Canceled`, і горутина не витікає;
- клієнт підключається через `grpc.NewClient()` з `insecure.NewCredentials()`, створює стаб `pb.NewMediaServiceClient(conn)`, викликає `SubmitJob` і виводить `job_id`;
- далі клієнт викликає `TrackProgress` і читає потік у циклі `stream.Recv()`; при `io.EOF` читання завершується, і клієнт викликає `GetJobStatus` для виведення фінального стану.
## Результати
 
Вивід консольного клієнта: створення завдання, потік прогресу від 25% до 100% та фінальний статус `COMPLETED`:
 
![Вивід клієнта](screenshots/Screenshot%202026-12-02%20202908.png)
 
Лог сервера: стадії, надіслані по потоку, і завершення відстеження прогресу:
 
![Лог сервера, стрімінг](screenshots/Screenshot%202026-12-02%20202915.png)
 
## Приклад виведення сервера
 
```
[server] starting media processing grpc service on :50051...
[storage] job registered: id=6d741355-7b21-418e-bf70-daf6138f3847 filename=input_video.mov format=MEDIA_FORMAT_MP4 status=QUEUED
[stream] client connected to track progress for jobid=6d741355-7b21-418e-bf70-daf6138f3847
[stream] jobid=6d741355-7b21-418e-bf70-daf6138f3847 -> sent stage "reading headers" (25%)
[stream] jobid=6d741355-7b21-418e-bf70-daf6138f3847 -> sent stage "transcoding media stream" (50%)
[stream] jobid=6d741355-7b21-418e-bf70-daf6138f3847 -> sent stage "optimizing size" (75%)
[stream] jobid=6d741355-7b21-418e-bf70-daf6138f3847 -> sent stage "process completed successfully" (100%)
[stream] progress tracking finished for jobid=6d741355-7b21-418e-bf70-daf6138f3847
```
 
## Приклад виведення клієнта
 
```
== media processing service cli client ==
[step 1] sending submitjob request...
[success] job created:
  - job id: 6d741355-7b21-418e-bf70-daf6138f3847
  - initial state: QUEUED
  - submitted at: 2026-12-02 20:28:59
[step 2] subscribing to server streaming: trackprogress...
  [25%] reading headers
  [50%] transcoding media stream
  [75%] optimizing size
  [100%] process completed successfully
[step 3] checking final job status via getjobstatus rpc...
  - current status: COMPLETED
  - progress: 100%
  - completed at: 2026-12-02 20:29:00
== processing pipeline finished successfully ==
```
 
Приклад відповіді `SubmitJob` (grpcurl):
 
```json
{
  "jobId": "3e09da0b-6dd6-4c8e-8277-858b961d9a86",
  "status": "QUEUED",
  "createdAt": "1796235806"
}
```
 
# Висновки
 
Під час роботи розроблено мікросервіс обробки медіафайлів, взаємодія з яким відбувається за протоколом gRPC. Контракт сервісу описано мовою Protocol Buffers (proto3) у файлі `media.proto`, який є єдиним джерелом правди для клієнта та сервера, а Go-код (структури, серверний інтерфейс і клієнтський стаб) згенеровано утилітою `protoc` із плагінами `protoc-gen-go` та `protoc-gen-go-grpc`. Реалізовано два Unary-методи: `SubmitJob` із валідацією запиту та `GetJobStatus`, який повертає стандартизовану помилку `codes.NotFound` для відсутнього завдання. Сховище завдань у пам'яті захищено `sync.RWMutex`, оскільки gRPC обробляє запити в окремих горутинах. Для потокового інформування про прогрес використано Server Streaming RPC: сервер надсилає оновлення через `stream.Send()`, а відстеження `stream.Context().Done()` гарантує, що при розриві з'єднання клієнтом обробка зупиняється і горутина не витікає. Консольний клієнт на `grpc.NewClient()` послідовно проходить увесь сценарій: створення завдання, читання потоку до `io.EOF` і перевірка фінального статусу. Роботу сервісу перевірено через `grpcurl` та власного Go-клієнта.
 
