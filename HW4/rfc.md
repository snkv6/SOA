# RFC: гарантированная доставка критичных уведомлений с failover между каналами

статус: предложено
требования всей платформы в requirements.md, тут только про доставку транзакционных

## 1) проблема

сейчас уведомления о списаниях и переводах каждая команда шлет сама, поэтому они иногда опаздывают, дублируются или не приходят вообще и никто об этом не знает
если клиент не узнал о списании, он не заметит мошенническую операцию

каналы разные:
push - бесплатно, 1-2 с, но может не быть токена, телефон офлайн или push выключены. дошло или нет знаем только если приложение само пришлет ack
sms - около 3 р, 2-10 с, надежно но провайдеры иногда падают. дошло или нет говорит отчет о доставке от провайдера, он называется DLR и идет от секунд до минуты
email - копейки, медленно, может уйти в спам. провайдер говорит только "принял", дошло ли до ящика не узнать

нужно: доставить хотя бы через один канал, самим переключаться на другой канал и другого провайдера, не слать дубли, тратить на sms поменьше и видеть что происходит с каждым уведомлением

не делаем тут: маркетинг и сервисные, шаблоны и тексты, выбор конкретных провайдеров

## 2) требования

функциональные:
FR-1 источник шлет уведомление с ключом идемпотентности и получает ответ что оно принято
FR-2 по настройкам пользователя строим цепочку каналов
FR-3 канал вернул ошибку или не подтвердил за таймаут, значит шлем в следующий
FR-4 повтор с тем же ключом не создает новое уведомление, если уже доставлено в следующий канал не шлем
FR-5 транзакционные нельзя отключить, можно выбрать что первое push или sms
FR-6 по ключу видно статус и все попытки с каналом, провайдером, временем и ошибкой, это для поддержки
FR-7 не сработал ни один канал - статус FAILED и алерт дежурным

цепочки:
по умолчанию push - sms - email
выбрал sms: sms - push - email
нет push токена: sms - email
нет почты: то же без email
email всегда последний тк медленный и доставку не подтвердить

что считаем "доставлено" и сколько ждем:
push - приложение прислало ack, ждем 10 с
sms - пришел DLR со статусом DELIVERED, ждем 60 с
email - провайдер принял письмо, ждем 30 с

нефункциональные:
NFR-1 от приема до отправки в первый канал p95 <= 2 с, доставка с failover p99 <= 90 с
NFR-2 0 потерь после ответа "принято", переживаем падение любого одного узла
NFR-3 >= 99.9% доставлено хотя бы одним каналом, неверные контакты не считаем
NFR-4 api приема доступно 99.95% в месяц
NFR-5 пик 1000/с по расчету ниже, запас *2 добавлением инстансов
NFR-6 sms <= 20% доставок
NFR-7 дубли в одном канале <= 0.01%
NFR-8 статус обновляется за <= 5 с, алерт если ошибок провайдера > 5% за 5 мин или FAILED > 0.1% за 15 мин

## 3) ASR

это ASR из requirements.md, которые касаются доставки. ASR-5 про кампании сюда не относится, а стоимость тут стала отдельным требованием ASR-7

ASR-1 (P1) доставка без потерь - FR-3, FR-7, NFR-2, NFR-3
ASR-2 (P1) низкая задержка, не зависит от остального трафика - NFR-1, NFR-5
ASR-3 (P2) устойчивость к провайдерам - FR-3, NFR-3, NFR-4
ASR-4 (P2) нет дублей при retry и failover - FR-4, NFR-7
ASR-6 (P3) наблюдаемость - FR-6, FR-7, NFR-8
ASR-7 (P3) минимальная стоимость - FR-2, NFR-6

почему так: потерянное или опоздавшее уведомление о списании это уже безопасность клиента, поэтому 1 и 2 главные. дубль бесит, но лучше дубль чем ничего, поэтому дубли ниже. экономить за счет гарантии нельзя, поэтому стоимость еще ниже

## 4) расчет нагрузки

транзакционные:
3 млн DAU * 2 = 6 млн в день
в среднем 6 млн / 86400 = примерно 70/с
пик посчитал двумя способами
*10 к среднему в вечерний час или в день зарплаты, получается 700/с
300к одновременно онлайн, если каждый делает операцию раз в 5 минут, то 300000 / 300 = 1000/с
беру 1000/с

для сравнения вся платформа 3 млн * 10 = 30 млн в день, около 350/с в среднем и 3500-5000/с в пике, т е критичные надо отделять, иначе они делят ресурсы с потоком в 5 раз больше

sms:
допустим 85% дойдет push, 15% уйдет в sms, это надо проверить, см Н-1 в requirements.md
6 млн * 15% = 900к в день, около 10/с в среднем и 150/с в пике
у провайдеров бывает лимит в сотни сообщений в секунду, поэтому провайдеров 2
email только если не сработал sms, это примерно 1% от sms, около 10к в день, нагрузки нет

деньги, если sms около 3 р, а push бесплатно:
все в sms: 6 млн в день = около 18 млн р в день, 540 млн в месяц
push первым, sms резервом: 900к в день = около 2.7 млн р в день, 80 млн в месяц
экономия примерно 85%, поэтому push первый

kafka в варианте 1:
на уведомление примерно 4 сообщения: входящее, команда в канал с учетом failover, подтверждение
1000 * 4 = 4000/с по 1 кб = примерно 4 мб/с, для kafka это мало, хватит 3 брокеров, а их и так 3 ради репликации

postgres в варианте 1:
на уведомление примерно 5 записей: insert уведомления, 1-2 insert попытки, update попытки, update уведомления
1000 * 5 = 5000 записей/с, строки мелкие, одна нормальная машина держит, но запас не бесконечный, см 9
примерно 1.5 кб на уведомление с попытками и индексами, 6 млн * 1.5 кб = около 9 гб в день, за 90 дней около 0.8 тб. поэтому партиции по дням, старые в архив и удаляем

redis: одно чтение настроек на уведомление, 1000/с, на всю платформу 5000/с, для redis это ничего

таймеры failover: из 1000 попыток в секунду по таймауту уходит примерно 150. выборка просроченных раз в секунду это где-то 150 строк по индексу

temporal в варианте 2:
workflow одного уведомления это 10-15 событий в истории: старт, настройки, отправка, таймер, signal, конец
1000 * 10-15 = 10-15к записей/с в хранилище temporal, это уже кластер cassandra на несколько нод

## 5) вариант 1: kafka + postgres + свой оркестратор

как работает:
источник шлет в api, api кладет в kafka и сразу отвечает
Delivery Orchestrator хранит состояние уведомления в postgres, выбирает канал и кладет команду в топик канала
отправщики push, sms и email читают свои топики и ходят к провайдерам
ack из приложения и DLR приходят в Receipts Gateway и через kafka возвращаются в оркестратор
нет подтверждения до дедлайна - оркестратор берет следующий канал

```plantuml
@startuml
!include <C4/C4_Container>

title Вариант 1: Kafka + PostgreSQL + свой оркестратор

Person(client, "Клиент банка")
System_Ext(sources, "Сервисы банка", "платежи, переводы")
System_Ext(providers, "Провайдеры", "FCM / APNs, sms, email")

System_Boundary(np, "Доставка критичных уведомлений") {
    Container(api, "Notification API", "Python, gRPC", "прием уведомлений, статус по ключу")
    ContainerQueue(kafka, "Kafka", "3 брокера, RF=3")
    Container(orch, "Delivery Orchestrator", "Python", "выбор канала, таймеры failover")
    ContainerDb(pg, "PostgreSQL", "Patroni", "состояние доставки")
    Container(prefs, "Preferences Service", "Python, Redis", "настройки и контакты")
    Container(senders, "Channel Senders", "Python", "воркер на каждый канал, retry, circuit breaker")
    Container(receipts, "Receipts Gateway", "Python, FastAPI", "подтверждения доставки")
}

Rel(sources, api, "уведомление", "gRPC")
Rel(api, kafka, "notifications.critical")
Rel(api, pg, "читает статус")
Rel(orch, kafka, "читает уведомления и подтверждения, пишет команды")
Rel(orch, pg, "состояние")
Rel(orch, prefs, "цепочка каналов")
Rel(senders, kafka, "читают команды")
Rel(senders, providers, "отправка")
Rel(providers, client, "push, sms, письмо")
Rel(client, receipts, "ack push")
Rel(providers, receipts, "DLR, webhooks")
Rel(receipts, kafka, "подтверждения")
@enduml
```

таблицы:

```sql
CREATE TABLE notifications (
    id UUID PRIMARY KEY,
    idempotency_key VARCHAR(255) NOT NULL UNIQUE,
    user_id UUID NOT NULL,
    text TEXT NOT NULL,
    status VARCHAR(20) NOT NULL,
    channels VARCHAR(10)[] NOT NULL,
    delivered_channel VARCHAR(10),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    delivered_at TIMESTAMPTZ
);

CREATE TABLE delivery_attempts (
    id UUID PRIMARY KEY,
    notification_id UUID NOT NULL REFERENCES notifications (id),
    channel VARCHAR(10) NOT NULL,
    provider VARCHAR(50),
    status VARCHAR(20) NOT NULL,
    deadline_at TIMESTAMPTZ NOT NULL,
    error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (notification_id, channel)
);

CREATE INDEX ix_attempts_deadline ON delivery_attempts (deadline_at) WHERE status = 'IN_PROGRESS';
```

обе таблицы с партициями по дням
статусы идут только вперед, если уже DELIVERED то поздняя ошибка или таймаут его не меняют

failover:
оркестратор раз в секунду забирает просроченные попытки

```sql
SELECT * FROM delivery_attempts
WHERE status = 'IN_PROGRESS' AND deadline_at < now()
ORDER BY deadline_at
LIMIT 500
FOR UPDATE SKIP LOCKED;
```

SKIP LOCKED тк инстансов оркестратора несколько, каждый берет свои строки и пропускает чужие, так одну попытку не обработают двое
попытку ставим в TIMEOUT, если уведомление еще не DELIVERED то создаем попытку в следующий канал и пишем команду в send.<канал>. каналы кончились - FAILED и алерт
если отправщик не смог отправить даже после своих retry и смены провайдера, он пишет FAILED в delivery.receipts и оркестратор переключается сразу, не дожидаясь таймаута

основной сценарий, push дошел:

```plantuml
@startuml
title Вариант 1: основной сценарий, push доставлен
autonumber

participant "Сервис платежей" as src
participant "Notification API" as api
queue "Kafka" as kafka
participant "Orchestrator" as orch
database "PostgreSQL" as pg
participant "Push Sender" as ps
participant "Приложение" as app
participant "Receipts Gateway" as rg

src -> api : SendNotification(key, user_id, text)
api -> kafka : notifications.critical
api --> src : принято
kafka -> orch : уведомление
orch -> pg : INSERT notification ON CONFLICT DO NOTHING,\nINSERT attempt push, deadline now + 10 с
orch -> ps : send.push через kafka
ps -> app : push через FCM / APNs
app -> rg : ack
rg -> orch : DELIVERED push через kafka
orch -> pg : notification DELIVERED
@enduml
```

failover, push не дошел и sms провайдер A лежит:

```plantuml
@startuml
title Вариант 1: failover push - SMS, провайдер A - B
autonumber

participant "Orchestrator" as orch
database "PostgreSQL" as pg
participant "Push Sender" as ps
participant "Приложение" as app
participant "SMS Sender" as ss
participant "SMS-провайдер A" as smsA
participant "SMS-провайдер B" as smsB
participant "Receipts Gateway" as rg

orch -> ps : send.push через kafka
ps -> app : push через FCM / APNs
note over app : телефон без интернета,\nack не приходит

== прошло 10 секунд ==

orch -> pg : SELECT просроченные попытки\nFOR UPDATE SKIP LOCKED
orch -> pg : push в TIMEOUT,\nINSERT attempt sms, deadline now + 60 с
orch -> ss : send.sms через kafka
ss -> smsA : отправить
smsA --> ss : 503
note over ss : retry тоже 503,\ncircuit breaker открылся, идем в B
ss -> smsB : отправить
smsB -> rg : DLR DELIVERED
rg -> orch : DELIVERED sms через kafka
orch -> pg : notification DELIVERED

alt push ack пришел позже
    app -> rg : ack
    rg -> orch : DELIVERED push
    orch -> pg : уже DELIVERED,\nтолько отмечаем попытку push
end
@enduml
```

технологии:
сервисы на python: asyncio, grpcio для gRPC, FastAPI для http, aiokafka для kafka, asyncpg для postgres
сервисы почти все время ждут ответа от провайдеров, kafka и бд, а ждать много всего сразу asyncio умеет нормально
команда python знает, а 1000/с это немного, если инстанса не хватит просто добавляем еще
kafka 3 брокера, RF=3, min.insync.replicas=2, acks=all - не теряет при падении брокера, и платформе она все равно нужна для маркетинга
postgres 16 + patroni с синхронной репликой - транзакции, unique индексы для идемпотентности, SKIP LOCKED для таймеров
redis sentinel для настроек
push через fcm и apns, других вариантов нет
sms и email по 2 провайдера, один провайдер это единая точка отказа
prometheus + grafana, opentelemetry + jaeger, логи в opensearch

ключ сообщения в kafka = notification_id, все события одного уведомления в одной партиции и идут по порядку
оффсет коммитим только после записи в postgres. упал посередине - сообщение прочитается заново, это at-least-once, а unique индексы не дадут дубль

как закрывает ASR:
ASR-1 - api отвечает "принято" только после записи в kafka с acks=all, т е минимум на 2 брокерах. состояние в postgres с синхронной репликой. дедлайн + следующий канал, все не сработало - FAILED и алерт
ASR-2 - свой топик notifications.critical и свои инстансы, маркетинг их не трогает. до первой отправки путь kafka - оркестратор - kafka - отправщик, это десятки мс. худший failover 10 с push + 60 с sms + 1 с на таймер = 71 с, влезает в 90
ASR-3 - retry с backoff и circuit breaker на провайдера в отправщиках, по 2 провайдера. весь канал лег - другой канал
ASR-4 - UNIQUE(idempotency_key) на входе, UNIQUE(notification_id, channel) значит в канал максимум одна попытка, перед следующим каналом проверка под FOR UPDATE что не DELIVERED. client_msg_id для sms и collapse id для push, даже если отправили дважды клиент увидит одно
ASR-6 - история попыток в postgres, метрики из раздела 8, трейс по notification_id
ASR-7 - push первый, sms только резерв, это примерно 15% вместо 100%

плюсы: технологии знакомые и kafka с postgres платформе нужны все равно, нагрузка небольшая, логика полностью наша
минусы: автомат, таймеры и retry пишем и тестируем сами, таймеры через опрос бд дают до +1 с, один primary postgres это потолок по записям

## 6) вариант 2: temporal

temporal это движок workflow. workflow пишется как обычная функция с циклами и ожиданием, а temporal сохраняет каждый шаг. если воркер упал workflow продолжится на другом с того же места. таймеры, retry и ожидание внешних событий через signal уже есть

каждое критичное уведомление - отдельный workflow:

```python
TIMEOUTS = {"push": 10, "sms": 60, "email": 30}
T = timedelta(seconds=10)


@workflow.defn
class DeliverCritical:
    def __init__(self):
        self.delivered = None

    @workflow.signal
    def delivered_signal(self, channel):
        self.delivered = channel

    @workflow.run
    async def run(self, n):
        channels = await workflow.execute_activity(get_channels, n.user_id, start_to_close_timeout=T)

        for ch in channels:
            try:
                await workflow.execute_activity(send, args=[ch, n], start_to_close_timeout=T,
                                                retry_policy=RetryPolicy(maximum_attempts=3))
            except ActivityError:
                continue

            try:
                await workflow.wait_condition(lambda: self.delivered is not None, timeout=TIMEOUTS[ch])
            except asyncio.TimeoutError:
                continue

            await workflow.execute_activity(save_status, args=[n.id, "DELIVERED", self.delivered], start_to_close_timeout=T)
            return

        await workflow.execute_activity(save_status, args=[n.id, "FAILED", ""], start_to_close_timeout=T)
        await workflow.execute_activity(alert, n.id, start_to_close_timeout=T)
```

get_channels, send, save_status, alert это обычные async функции с @activity.defn, внутри них уже ходим в redis, провайдеров и postgres
если push ack пришел поздно, пока ждем sms, то signal все равно поставит delivered и цикл закончится, это ок

workflow_id = ключ идемпотентности, второй workflow с таким id temporal не запустит

```plantuml
@startuml
!include <C4/C4_Container>

title Вариант 2: Temporal workflow

Person(client, "Клиент банка")
System_Ext(sources, "Сервисы банка", "платежи, переводы")
System_Ext(providers, "Провайдеры", "FCM / APNs, sms, email")

System_Boundary(np, "Доставка критичных уведомлений") {
    Container(api, "Notification API", "Python, gRPC", "прием уведомлений, статус по ключу")
    Container(temporal, "Temporal Cluster", "", "хранит workflow, таймеры, retry")
    ContainerDb(tstore, "Хранилище Temporal", "Cassandra, Elasticsearch", "история workflow")
    Container(workers, "Delivery Workers", "Python, temporalio", "workflow и отправка в каналы")
    Container(prefs, "Preferences Service", "Python, Redis", "настройки и контакты")
    ContainerDb(pg, "PostgreSQL", "", "итоговые статусы")
    Container(receipts, "Receipts Gateway", "Python, FastAPI", "подтверждения доставки")
}

Rel(sources, api, "уведомление", "gRPC")
Rel(api, temporal, "StartWorkflow")
Rel(api, pg, "читает статус")
Rel(temporal, tstore, "история")
Rel(workers, temporal, "берут задачи")
Rel(workers, prefs, "цепочка каналов")
Rel(workers, pg, "итоговый статус")
Rel(workers, providers, "отправка")
Rel(providers, client, "push, sms, письмо")
Rel(client, receipts, "ack push")
Rel(providers, receipts, "DLR, webhooks")
Rel(receipts, temporal, "signal delivered")
@enduml
```

основной сценарий, push дошел:

```plantuml
@startuml
title Вариант 2: основной сценарий, push доставлен
autonumber

participant "Сервис платежей" as src
participant "Notification API" as api
participant "Temporal" as tc
participant "Delivery Worker" as w
participant "Приложение" as app
participant "Receipts Gateway" as rg

src -> api : SendNotification(key, user_id, text)
api -> tc : StartWorkflow, workflow_id = key
note right of tc : если workflow с таким id уже есть,\nвторой не создается
api --> src : принято
tc -> w : задача workflow
w -> app : activity Send push через FCM / APNs
w -> tc : ждать signal delivered 10 с
app -> rg : ack
rg -> tc : SignalWorkflow delivered push
tc -> w : signal
w -> w : SaveStatus DELIVERED,\nworkflow завершен
@enduml
```

failover, push не дошел и sms провайдер A лежит:

```plantuml
@startuml
title Вариант 2: failover push - SMS, провайдер A - B
autonumber

participant "Temporal" as tc
participant "Delivery Worker" as w
participant "Приложение" as app
participant "SMS-провайдер A" as smsA
participant "SMS-провайдер B" as smsB
participant "Receipts Gateway" as rg

w -> app : activity Send push через FCM / APNs
w -> tc : ждать signal delivered 10 с
note over app : телефон без интернета,\nack не приходит

== прошло 10 секунд ==

tc -> w : таймер сработал, signal не было
w -> smsA : activity Send sms
smsA --> w : 503
note over w : retry policy тоже 503,\ncircuit breaker открылся, идем в B
w -> smsB : отправить
w -> tc : ждать signal delivered 60 с
smsB -> rg : DLR DELIVERED
rg -> tc : SignalWorkflow delivered sms
tc -> w : signal
w -> w : SaveStatus DELIVERED,\nworkflow завершен
@enduml
```

технологии: temporal self-hosted, под ним cassandra на 3+ ноды под 10-15к записей/с и elasticsearch для поиска, воркеры на python через temporalio, redis sentinel для настроек, postgres для итоговых статусов, temporal ui + prometheus + grafana

как закрывает ASR:
ASR-1 - workflow сохранен в cassandra до ответа "принято", воркер упал - продолжит другой. таймер и следующий канал прямо в коде
ASR-2 - своя task queue и свои воркеры, но каждый шаг идет через кластер temporal с записью в историю, переходов больше чем в варианте 1. зато таймеры точные без опроса
ASR-3 - retry policy на activity встроен, circuit breaker и смена провайдера внутри activity, failover в цикле workflow
ASR-4 - workflow_id = ключ, второй не запустится. внутри workflow шаги строго по очереди, после signal следующий канал не вызывается
ASR-6 - temporal ui показывает историю каждого workflow из коробки + итоговые статусы в postgres
ASR-7 - так же, push первый

плюсы: логика это короткая функция, таймеры и retry писать не надо, история из коробки, сценарий легко усложнять, например добавить звонок из колл-центра после всех каналов
минусы: новая тяжелая инфра temporal + cassandra + elasticsearch ради одной подсистемы, 10-15к записей/с в cassandra, у команды нет опыта, workflow должен быть детерминированным и в этом легко ошибиться, упал temporal - встала вся доставка критичных

## 7) сравнение

без потерь: оба ок, в 1 kafka acks=all и postgres с репликой, во 2 история в cassandra
задержка: в 1 меньше переходов но таймеры с точностью до 1 с, во 2 больше записей на шаг зато таймеры точные
провайдеры: в 1 retry и breaker пишем сами, во 2 retry встроен
дубли: оба ок, в 1 unique индексы, во 2 уникальный workflow_id
стоимость: одинаково
наблюдаемость: в 1 историю и экраны делаем сами, во 2 temporal ui
код: в 1 свой автомат, во 2 короткий workflow
инфра: в 1 kafka и postgres уже есть, во 2 новый кластер
хранилище в пике: в 1 около 5к записей/с в postgres, во 2 10-15к в cassandra
опыт команды: в 1 есть, во 2 нет

## 8) решение

выбираю вариант 1

почему:
1. сценарий простой, максимум 3 канала с таймаутами, это маленький автомат на 4 статуса попытки и 3 статуса уведомления. temporal хорош на длинных сложных сценариях, а тут это почти не нужно
2. kafka платформе все равно нужна для кампаний и сервисных, postgres команда знает. temporal это еще кластер с cassandra и elasticsearch который надо поднимать и чинить ради одной подсистемы
3. по расчету в 1 около 5к записей/с в postgres и 4 мб/с в kafka, это немного. во 2 записей в 2-3 раза больше и нужна cassandra
4. меньше шагов на пути, проще держать p95 <= 2 с
5. упал temporal - встала вся доставка. в 1 части независимы, упал sms sender - push работает

когда пересмотреть: если появятся сложные сценарии вроде нескольких подтверждений, эскалации в колл-центр или ожидания действий пользователя часами, свой автомат разрастется и temporal станет выгоднее

наблюдаемость в выбранном варианте:
поддержка смотрит GetStatus(idempotency_key) в api: статус, канал, все попытки с ошибками

метрики:
notifications_accepted_total, notifications_delivered_total{channel}, notifications_failed_total
delivery_latency_seconds{channel} гистограмма, отсюда p95/p99
failover_total{from, to} сколько переключений и куда
provider_errors_total{provider}, circuit_breaker_state{provider}
sms_share доля sms

алерты:
ошибки провайдера > 5% за 5 мин
FAILED > 0.1% за 15 мин
p95 до первой отправки > 2 с
sms > 20% за час, значит что-то с push
lag консьюмеров notifications.critical > 1000

трейсы: notification_id идет через все сервисы и заголовки kafka через opentelemetry, в jaeger видно весь путь одного уведомления

## 9) компромиссы и ограничения

дубль в разных каналах возможен: push опоздал, мы уже отправили sms, потом push все-таки дошел и клиент получил оба. это специально, для критичных лучше два чем ни одного. в одном канале дублей нет

"гарантированная доставка" это на самом деле "попробовали все каналы и знаем результат". если телефон выключен неделю и почты нет, то доставить нельзя, система это видит, ставит FAILED и шлет алерт, но исправить не может

email подтверждается слабо, доставлено = провайдер принял, а не клиент увидел. поэтому он последний

старые версии приложения без ack всегда будут уходить по таймауту в sms, это лишние деньги, нужно мигрировать пользователей на новую версию

худший failover где-то 71 с. таймауты бесконечно резать нельзя, чем короче тем больше ложных failover и лишних sms

автомат, таймеры и retry пишем сами, кода и тестов больше чем с temporal

один primary postgres держит наш пик с запасом примерно *2-3, дальше шардирование по user_id

порядок между разными уведомлениями не гарантирован, sms о первой операции может прийти после push о второй. внутри одного уведомления порядок есть, тк ключ kafka = notification_id

## 10) риски

главные неопределенности уже есть в requirements.md: Н-1 сколько push реально доходит, Н-2 через сколько приходит DLR, Н-4 реальный пик. от них зависят доля sms, таймауты и запас по postgres, поэтому их проверяем до запуска и по результатам правим цифры в rfc

еще два риска именно для доставки:

лимиты sms провайдеров на скорость
что делаем: узнать по договору, пик в 150/с должен влезать в сумму лимитов двух провайдеров с запасом

ios/android могут не дать приложению отправить ack из-за энергосбережения
что делаем: проверить на популярных моделях, если ack часто теряется то увеличить таймаут push или считать ack по открытию приложения
