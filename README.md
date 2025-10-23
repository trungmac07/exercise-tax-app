# Demo for exercise

## 1. Entity

## 2. Sync CRUD

| Method | URL                                                                     | Data                                                                                                                            | Note                                                                                 |
|--------|-------------------------------------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------|--------------------------------------------------------------------------------------|
| POST   | http://localhost:8080/api/v1/people                                     | <pre>{<br>  "firstName": "Van A",<br>  "lastName": "Le",<br>  "dateOfBirth": "1991-11-29",<br>  "taxNumber": "TAX01"<br>}</pre> |                                                                                      |
| GET    | http://localhost:8080/api/v1/people                                     |                                                                                                                                 | Get all people                                                                       |
| GET    | http://localhost:8080/api/v1/people/tax/TAX01                           |                                                                                                                                 | Find a person by the tax number                                                      |
| GET    | http://localhost:8080/api/v1/people?nameStartsWith=mi&ageGreaterThan=30 |                                                                                                                                 | fetch all whose firstname or lastname start with "Mi" and they are older than 30 y.o |
| PUT    | http://localhost:8080/api/v1/people/1                                   | <pre>{<br>  "lastName": "Changed name" <br>}</pre>                                                                              |                                                                                      |
| DELETE | http://localhost:8080/api/v1/people/1                                   |                                                                                                                                 |                                                                                      |

## 3. Async CUD

| Method | URL                                         | Data                                                                                                                                | Note |
|--------|---------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------|------|
| POST   | http://localhost:8080/api/v1/people/async   | <pre>{<br>  "firstName": "Thi B",<br>  "lastName": "Nguyen",<br>  "dateOfBirth": "2000-07-02",<br>  "taxNumber": "TAX02"<br>}</pre> |      |
| PUT    | http://localhost:8080/api/v1/people/async/1 | <pre>{<br>  "lastName": "Changed name" <br>}</pre>                                                                                  |      |
| DELETE | http://localhost:8080/api/v1/people/async/1 |                                                                                                                                     |      |

## 4. Tax calculation

| Method | URL                                          | Data                                                                               | Note                        |
|--------|----------------------------------------------|------------------------------------------------------------------------------------|-----------------------------|
| POST   | http://localhost:8081/api/v1/tax-calculation | <pre>{<br>  "taxNumber": "TAX01",<br>  "taxAmount": 1, <br>  "error": 0<br>}</pre> |                             |
| GET    | http://localhost:8080/api/v1/people/1        |                                                                                    | Check for increased taxDebt |

## 5. Unblocking Retry

| Method | URL                                          | Data                                                                               | Note                        |
|--------|----------------------------------------------|------------------------------------------------------------------------------------|-----------------------------|
| POST   | http://localhost:8081/api/v1/tax-calculation | <pre>{<br>  "taxNumber": "TAX01",<br>  "taxAmount": 1, <br>  "error": 5<br>}</pre> |                             |
| POST   | http://localhost:8081/api/v1/tax-calculation | <pre>{<br>  "taxNumber": "TAX01",<br>  "taxAmount": 1, <br>  "error": 0<br>}</pre> |                             |
| GET    | http://localhost:8080/api/v1/people/1        |                                                                                    | Check for increased taxDebt |

- Check log from docker
- When first message fails, the second one comes to process immediately and first message is moved to retry topic (
  `simulate`)
- If number of attempts exhausted, message will be moved to the dead letter topic (`Received dead letter event`)

## 6. Blocking Retry

| Method | URL                                                | Data                                                                               | Note                        |
|--------|----------------------------------------------------|------------------------------------------------------------------------------------|-----------------------------|
| POST   | http://localhost:8081/api/v1/tax-calculation/batch | <pre>{<br>  "taxNumber": "TAX01",<br>  "taxAmount": 1, <br>  "error": 5<br>}</pre> |                             |
| POST   | http://localhost:8081/api/v1/tax-calculation/batch | <pre>{<br>  "taxNumber": "TAX01",<br>  "taxAmount": 1, <br>  "error": 0<br>}</pre> |                             |
| GET    | http://localhost:8080/api/v1/people/1              |                                                                                    | Check for increased taxDebt |

- Check log from docker
- When first message fails, whole batch will run retry and all batches after will wait (`Received dead letter event`) (
  `Successfully updated person debt`)

## 7. Manual consumption

| Method | URL                                        | Data                                                                                                                                                   | Note |
|--------|--------------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------|------|
| POST   | http://localhost:8083/api/v1/events/batch  | <pre>[<br>  "a","b","c","d","e",<br>  "f","g","h","i","j",<br>  "k","l","m","n","o",<br>  "p","q","r","s","t",<br>  "u","v","w","x","y","z"<br>]</pre> 
| GET    | http://localhost:8083/api/v1/events?max=10 |                                                                                                                                                        |      |

- Poll messages manually from Kafka.
- Get the first `n` messages from the polled batch.
- Update offsets for each partition:
    - For partitions where messages are consumed:
      Commit the offset to the last consumed message.
    - For partitions where messages are polled but not consumed:
      Commit the offset to the first message in the polled batch.

## 8. Scheduler

- Find log for "Called consumer"

## 9. JIB

```
mvn clean package
mvn jib:dockerBuild
docker images
```

## 10. Audit

### Request audit

```bash
docker ps #find for db_person container ID 
docker exec -it containerId psql -U pgusername tax_users   

# inside container
\x
select * from audit_logs;
```

### Event audit

```bash
docker ps #find for db_person container ID 
docker exec -it containerId psql -U pgusername tax_users   

# inside container
\x
select * from event_audit_logs;
```