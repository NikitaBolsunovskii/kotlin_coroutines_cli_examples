package ru.bolsco.flow

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.Job
import kotlinx.coroutines.ObsoleteCoroutinesApi
import kotlinx.coroutines.cancel
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.BufferOverflow
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.ReceiveChannel
import kotlinx.coroutines.channels.SendChannel
import kotlinx.coroutines.channels.actor
import kotlinx.coroutines.channels.consumeEach
import kotlinx.coroutines.channels.produce
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.buffer
import kotlinx.coroutines.flow.cancellable
import kotlinx.coroutines.flow.catch
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.conflate
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.flowOn
import kotlinx.coroutines.flow.fold
import kotlinx.coroutines.flow.launchIn
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.onCompletion
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.flow.onEmpty
import kotlinx.coroutines.flow.onStart
import kotlinx.coroutines.flow.retry
import kotlinx.coroutines.flow.shareIn
import kotlinx.coroutines.flow.stateIn
import kotlinx.coroutines.flow.take
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.selects.select
import ru.bolsco.common.InputProcessor
import java.io.File
import kotlin.math.sin

object ChannelFlowRunner {

    private enum class Case(val description: String) {
        CHANNEL_SEND_RECEIVE("Кейс с заранее известным количеством сообщений"),
        CHANNEL_SEND_RECEIVE_WITH_FOR("Кейс с заранее неизвестным количеством сообщений у ресивера, используем for"),
        CHANNEL_SEND_RECEIVE_WITH_CONSUME("Кейс с заранее неизвестным количеством сообщений у ресивера, используем consumeEach"),
        CHANNEL_DIVIDED_INTO_SEND_AND_RECEIVE_CHANNELS("Кейс с ''разделением'' одного канала на отдельные для отправки и получения"),
        PRODUCE_AS_A_PRODUCER("Кейс с созданием producer сразу методом produce"),
        ACTOR_AS_AN_EXAMPLE_OF_MAILBOX_CHANNEL("Кейс с созданием actor"),
        CHANNEL_CAPACITY_EXAMPLES("Примеры различных вместимостей каналов"),
        FAN_IN_FAN_OUT("Кейс с множеством отправителей и получателей"),
        SELECT_AND_CHANNELS("Кейс с использование select при получении из каналов"),
        FIBONACCI_FLOW("Кейс с формированием последовательности Фибоначчи через Flow"),
        TRANSFORMATION_WITH_FLOW("Кейс с использованием преобразований Flow"),
        BACKPRESSURE_AND_FLOWS("Кейс с использованием буфера между эмиттером и ресивером"),
        COROUTINE_CONTEXT_AND_FLOWS("Кейс с переключением контекста при работе с flow"),
        EXCEPTIONS_IN_FLOWS("Кейс с обработкой исключений в Flow"),
        CANCELLING_FLOW("Кейс с отменой работающих потоков"),
        SHARED_FLOW("Кейс с использованием \"горячего\" потока SharedFlow"),
        MUTABLE_SHARED_FLOW("Кейсы с использованием изменяемого MutableSharedFlow"),
        STATE_FLOW_AND_MUTABLE_STATE_FLOW("Кейсы с использованием StateFlow"),
    }
    fun start() {
        println("Примеры с Channel, Flow:")
        Case.entries.forEach {
            println("${it.ordinal} ${it.description}")
        }
        val validInputs = Case.entries.map { it.ordinal }.toSet()
        val input = InputProcessor.processIntInput(validInputs)
        when (val case = Case.entries[input]) {
            Case.CHANNEL_SEND_RECEIVE -> invokeWithDescription(
                description = case.description,
                caseLogic = ::channelSenReceiveCase
            )
            Case.CHANNEL_SEND_RECEIVE_WITH_FOR -> invokeWithDescription(
                description = case.description,
                caseLogic = ::channelSendReceiveWithForOnReceiverCase
            )
            Case.CHANNEL_SEND_RECEIVE_WITH_CONSUME -> invokeWithDescription(
                description = case.description,
                caseLogic = ::channelSendReceiveWithConsumeEachOnReceiverCase
            )
            Case.CHANNEL_DIVIDED_INTO_SEND_AND_RECEIVE_CHANNELS -> invokeWithDescription(
                description = case.description,
                caseLogic = ::channelDividedIntoSendAndReceiveChannelCase
            )
            Case.PRODUCE_AS_A_PRODUCER -> invokeWithDescription(
                description = case.description,
                caseLogic = ::produceAsAProducerCase
            )
            Case.ACTOR_AS_AN_EXAMPLE_OF_MAILBOX_CHANNEL -> invokeWithDescription(
                description = case.description,
                caseLogic = ::actorAsAnExampleOfMailboxChannelCase
            )
            Case.CHANNEL_CAPACITY_EXAMPLES -> invokeWithDescription(
                description = case.description,
                caseLogic = ::channelCapacityExamplesCase
            )
            Case.FAN_IN_FAN_OUT -> invokeWithDescription(
                description = case.description,
                caseLogic = ::fanInFanOutCase
            )
            Case.SELECT_AND_CHANNELS -> invokeWithDescription(
                description = case.description,
                caseLogic = ::selectAndChannelsCase
            )
            Case.FIBONACCI_FLOW -> invokeWithDescription(
                description = case.description,
                caseLogic = ::fibonacciFlowCase
            )
            Case.TRANSFORMATION_WITH_FLOW -> invokeWithDescription(
                description = case.description,
                caseLogic = ::transformationWithFlowCase
            )
            Case.BACKPRESSURE_AND_FLOWS -> invokeWithDescription(
                description = case.description,
                caseLogic = ::backpressureAndFlowsCase
            )
            Case.COROUTINE_CONTEXT_AND_FLOWS -> invokeWithDescription(
                description = case.description,
                caseLogic = ::coroutineContextAndFlowsCase
            )
            Case.EXCEPTIONS_IN_FLOWS -> invokeWithDescription(
                description = case.description,
                caseLogic = ::exceptionsInFlowCase
            )
            Case.CANCELLING_FLOW -> invokeWithDescription(
                description = case.description,
                caseLogic = ::cancellingFlowCase
            )
            Case.SHARED_FLOW -> invokeWithDescription(
                description = case.description,
                caseLogic = ::sharedFlowCase
            )
            Case.MUTABLE_SHARED_FLOW -> invokeWithDescription(
                description = case.description,
                caseLogic = ::mutableSharedFlowCase
            )
            Case.STATE_FLOW_AND_MUTABLE_STATE_FLOW -> invokeWithDescription(
                description = case.description,
                caseLogic = ::stateFlowAndMutableStateFlowCase
            )
        }
    }
}

private fun stateFlowAndMutableStateFlowCase() {
    println("1. Пример с подпиской на StateFlow")
    runBlocking {
        val coldFlow = flow {
            emit(1)
            delay(100)
            emit(2)
            delay(100)
            emit(3)
        }

        val stateFlow: StateFlow<Int> = coldFlow.stateIn(
            scope = this,
            started = SharingStarted.Eagerly,
            initialValue = 0,
        )

        val job = launch {
            stateFlow.collect {
                println("stateFlow получил: $it")
            }
        }

        delay(500)
        job.cancel()

    }
    println()
    println("2. Пример с использование MutableStateFlow")
    runBlocking {
        val service = ExchangeRateService()
        val job = launch {
            service.currentRate.collect {
                println("Подписчик на сервис получил значение: $it")
            }
        }

        delay(100L)

        service.updateRate(ExchangeRate("USD/EUR", 0.86))
        delay(500L)
        service.updateRate(ExchangeRate("USD/EUR", 0.87))
        delay(500L)
        service.updateRate(ExchangeRate("USD/EUR", 0.88))

        delay(1000L)
        job.cancel()
    }
}

data class ExchangeRate(val pair: String, val rate: Double)

class ExchangeRateService {
    private val _currentRate = MutableStateFlow(ExchangeRate("USD/EUR", 0.85))
    val currentRate: StateFlow<ExchangeRate> = _currentRate.asStateFlow()

    fun updateRate(newRate: ExchangeRate) {
        _currentRate.value = newRate
    }
}

private fun mutableSharedFlowCase() {
    println("1. Пример отправки и получения для MutableSharedFlow")
    runBlocking {
        val mutableSharedFlow = MutableSharedFlow<String>(replay = 0)

        val job = launch {
            mutableSharedFlow.collect { value ->
                println("Подписчик получил: $value")
            }
        }

        launch {
            mutableSharedFlow.emit("Привет!")
            mutableSharedFlow.emit("Как дела?")
        }

        delay(100)
        job.cancel()
    }
    println()
    println("2. Пример - управляемый размер буфера MutableSharedFlow")
    runBlocking {
        val flowReplay = MutableSharedFlow<Int>(replay = 2, extraBufferCapacity = 0)

        flowReplay.emit(1)
        flowReplay.emit(2)
        flowReplay.emit(3)

        println("Кэш replay: ${flowReplay.replayCache}")
    }
    println()
    println("3. Пример - поведение при переполнении буфера")
    runBlocking {
        val sharedFlow = MutableSharedFlow<Int>(
            replay = 2,
            extraBufferCapacity = 1,
            onBufferOverflow = BufferOverflow.SUSPEND
        )
        val job = launch {
            sharedFlow.collect { value ->
                println("Подписчик получил: $value")
                delay(500L)
            }
        }
        delay(100L)
        for (i in 1..4) {
            println("Генерируем $i")
            sharedFlow.emit(i)
            println("Готово: $i")
            println("После emit($i): replayCache = ${sharedFlow.replayCache}")
        }
        delay(2000L)
        job.cancel()
    }
    println()
    println("4. Пример с tryEmit")
    runBlocking {
        val sharedFlow = MutableSharedFlow<Int>(
            replay = 2,
            extraBufferCapacity = 1,
            onBufferOverflow = BufferOverflow.SUSPEND
        )

        val job = launch {
            sharedFlow.collect { value ->
                println("Подписчик получил: $value")
                delay(500L)
            }
        }

        delay(100L)

        for (i in 1..4) {
            println("tryEmit($i): ${sharedFlow.tryEmit(i)}")
        }

        delay(2000L)

        println("tryEmit(5): ${sharedFlow.tryEmit(5)}")

        delay(1000L)
        job.cancel()
    }
    println()
    println("5. Архитектурный прием: скрываем MutableSharedFlow и даем доступ к SharedFlow")
    runBlocking {
        val station = WeatherStation()

        val job = launch {
            station.updates.collect { update ->
                println("Получено обновление погоды: $update")
                delay(500L)
            }
        }

        delay(100L)

        station.sendUpdate(WeatherUpdate(25, "Ясно"))
        delay(100L)

        station.sendUpdate(WeatherUpdate(22, "Облачно"))
        delay(100L)

        station.sendUpdate(WeatherUpdate(18, "Дождь"))

        delay(2000L)
        job.cancel()
    }
    println()
    println("6. Пример с использование WhileSubscribed")
    runBlocking {
        val scope = CoroutineScope(Job() + Dispatchers.Default)

        val sharedFlow = coldFlow().shareIn(
            scope = scope,
            started = SharingStarted.WhileSubscribed(stopTimeoutMillis = 0, replayExpirationMillis = 1300),
            replay = 2
        )

        val job1 = launch {
            sharedFlow.take(5).collect { println("Первый получил $it") }
        }
        job1.join()

        delay(400)

        val job2 = launch {
            sharedFlow.take(5).collect { println("Второй получил $it") }
        }
        job2.join()
        scope.cancel()
    }
}

private fun coldFlow(): Flow<Int> = flow {
    for (i in 1..5) {
        emit(i)
        delay(100)
    }
}

private data class WeatherUpdate(val temperature: Int, val condition: String)

private class WeatherStation {
    private val _updates = MutableSharedFlow<WeatherUpdate>()
    val updates: SharedFlow<WeatherUpdate> = _updates.asSharedFlow()

    suspend fun sendUpdate(update: WeatherUpdate) {
        _updates.emit(update)
    }
}
private fun sharedFlowCase() {
    runBlocking {
        val shareScope = CoroutineScope(Job() + Dispatchers.Default)

        val coldFlow = flow {
            for (i in 1..5) {
                emit(i)
                delay(100L)
            }
        }

        val sharedFlow = coldFlow.shareIn(
            scope = shareScope,
            started = SharingStarted.Eagerly,
            replay = 0
        )

        val job1 = launch {
            sharedFlow.collect { println("Коллектор 1 получил: $it") }
        }

        delay(250L)

        val job2 = launch {
            sharedFlow.collect { println("Коллектор 2 получил: $it") }
        }

        delay(600L)

        job1.cancel()
        job2.cancel()

        shareScope.cancel()
    }
}

private fun cancellingFlowCase() {
    println("1. Пример с отменой потока созданного flow")
    runBlocking {
        launch {
            busyFlow()
                .collect { value ->
                    println(value)
                    if (value > 10) {
                        cancel("Превышен порог")
                    }
                }
        }
    }
    println("2. Пример с отменой потока созданного не через метод flow, а, например, asFlow")
    runBlocking {
        launch {
            (1..20).asFlow()
                .map { i ->
                    var dummy = 0
                    for (j in 1..1_000_000) {
                        dummy += j % 5
                    }
                    i
                }
                .cancellable()
                .collect { value ->
                    println(value)
                    if (value > 10) {
                        cancel("Превышен порог")
                    }
                }
        }
    }
}

private fun busyFlow(): Flow<Int> = flow {
    for (i in 1..20) {
        var dummy = 0
        for (j in 1..1_000_000) {
            dummy += j % 5
        }
        emit(i)
    }
}

private fun exceptionsInFlowCase() {
    println("1. Пример с прямой обработкой исключений через try/catch")
    runBlocking {
        try {
            divisionFlow().collect { value ->
                println("Получили $value")
            }
        } catch (e: ArithmeticException) {
            println("Поймано исключение: ${e.message}")
        } finally {
            println("Поток завершен")
        }
    }
    println()
    println("2. Пример с обработкой исключений методами flow: catch, onCompletion")
    runBlocking {
        divisionFlow()
            .catch { e ->
                println("Поймано исключение: ${e.message}")
            }
            .onCompletion {
                println("Поток завершен")
            }
            .collect { value ->
                println(value)
            }
    }
    println()
    println("3. Пример с генерацией значения дефолтного при исключении")
    runBlocking {
        divisionFlow()
            .catch { e ->
                println("Поймано исключение: ${e.message}")
                emit(-1)
            }
            .onCompletion {
                println("Поток завершен")
            }
            .collect { value ->
                println(value)
            }
    }
    println()
    println("4. Пример обработки исключения через onCompletion")
    try {
        runBlocking {
            divisionFlow()
                .onCompletion { cause ->
                    if (cause != null) {
                        println("Поток завершился с ошибкой: ${cause.message}")
                    } else {
                        println("Поток успешно завершен")
                    }
                }
                .collect { value ->
                    println(value)
                }
        }
    } catch (e: ArithmeticException) {
        println("runBlocking завершился с ошибкой: ${e.message}")
    }
    println()
    println("5. Пример, где вся логика обработки идет выше по цепочке, а collect - последний")
    runBlocking {
        divisionFlow()
            .onEach { value ->
                println(value)
            }
            .catch { e ->
                emit(-1)
            }
            .onCompletion { cause ->
                if (cause != null) {
                    println("Поток завершился с ошибкой: ${cause.message}")
                } else {
                    println("Поток успешно завершен")
                }
            }
            .collect()
    }
    println()
    println("6. Пример с повторением попыток через retry/retryWhen. Бессмысленно для текущего флоу, но может быть полезно для flow взаимодействующих с внешними системами")
    runBlocking {
        divisionFlow()
            .retry(3) { e ->
                println("Ошибка: ${e.message}. Повторная попытка...")
                true // результат лямбды: повторить ли выполнение потока
            }
            .catch { e ->
                println("Поток завершился ошибкой: ${e.message}")
            }
            .collect { value ->
                println("Получили $value")
            }
    }
    println()
    println("7. Пример методов потока onStart, onEach, onCompletion, onEmpty.")
    runBlocking {
        divisionFlow(true)
            .onStart { println("Начинается обработка пустого flow") }
            .onEmpty { println("Поток пустой!") }
            .onEach { value -> println("Получено значение $value") }
            .catch { _ -> emit(-1) }
            .onCompletion { cause ->
                if (cause != null) {
                    println("Поток завершился с ошибкой: ${cause.message}")
                } else {
                    println("Поток успешно завершен")
                }
            }
            .collect()
        divisionFlow(false)
            .onStart { println("Начинается обработка не пустого flow") }
            .onEmpty { println("Поток пустой!") }
            .onEach { value -> println("Получено значение $value") }
            .catch { _ -> emit(-1) }
            .onCompletion { cause ->
                if (cause != null) {
                    println("Поток завершился с ошибкой: ${cause.message}")
                } else {
                    println("Поток успешно завершен")
                }
            }
            .collect()
    }

}

private fun divisionFlow(nothing: Boolean = false): Flow<Int> = flow {
    if (nothing) return@flow
    for (i in 1..3) {
        val result = 10 / (i - 2)
        emit(result)
    }
}


private fun coroutineContextAndFlowsCase() {
    runBlocking {
        println("1. Пример с обработкой flow в контексте Dispatchers.IO")
        val tempFile = File.createTempFile("large_file", ".txt")
        tempFile.writeText("Lorem ipsum dolor sit amet, consectetur adipiscing elit.\n".repeat(10))
        println("Временный файл создан в: ${tempFile.absolutePath}")

        flow {
            for (line in tempFile.readLines()) {
                emit(line)
            }
        }
            .map { prepareForTokenization(it) }
            .flowOn(Dispatchers.IO)
            .collect { processedLine ->
                println(processedLine)
            }
    }
    runBlocking {
        println("2. Пример с обработкой flow в контексте Dispatchers.IO но через launchIn и Job")
        val tempFile = File.createTempFile("large_file", ".txt")
        tempFile.writeText("Lorem ipsum dolor sit amet, consectetur adipiscing elit.\n".repeat(10))
        println("Временный файл создан в: ${tempFile.absolutePath}")

        flow {
            for (line in tempFile.readLines()) {
                emit(line)
            }
        }
            .map { prepareForTokenization(it) }
            .onEach { println(it) }
            .launchIn(CoroutineScope(Dispatchers.IO))
            .join()
    }
}

private fun prepareForTokenization(input: String): String {
    return input.trim()
        .lowercase()
        .replace(Regex("[^\\p{L}\\p{Nd}\\s]"), "")
}


private fun backpressureAndFlowsCase() {
    println("1. Пример с буфером на 64 элемента, остаток обработается медленно, но обработается.")
    runBlocking {
        val startTime = System.currentTimeMillis()
        (1..100).asFlow() // быстрый эмиттер
            .map { value ->
                println("Сгенерировали $value за ${System.currentTimeMillis() - startTime} мс")
                value
            }
            .buffer()
            .collect { value ->
                delay(300) // медленный коллектор
                println("Собрали $value за ${System.currentTimeMillis() - startTime} мс")
            }
    }
    println()
    println("2. Пример с conflated буфером, элементы, которые не были обработаны ресивером будут потеряны.")
    runBlocking {
        val startTime = System.currentTimeMillis()
        (1..100).asFlow() // быстрый эмиттер
            .map { value ->
                println("Сгенерировали $value за ${System.currentTimeMillis() - startTime} мс")
                value
            }
            .conflate()
            .collect { value ->
                delay(300) // медленный коллектор
                println("Собрали $value за ${System.currentTimeMillis() - startTime} мс")
            }
    }
}

private fun transformationWithFlowCase() {
    runBlocking {
        println("Синусы углов 0, 30, 45, 60, 90 градусов:")
        flowOf(0,30,45,60,90)
            .map { it.toDouble() }
            .map { Math.toRadians(it) }
            .map { sin(it) }
            .collect { print("$it ") }
        println()
    }
    runBlocking {
        println("Преобразовываем результат suspend функции в flow и обрабатываем:")
//        ::someDataFromSuspendFunction.asFlow() - эквивалентна коду ниже
//        flow {
//            emit(someDataFromSuspendFunction())
//        }
        ::someDataFromSuspendFunction.asFlow()
            .map { it.trim() }
            .map { it.lowercase() }
            .map { it.replace(" ", ".") }
            .map { "$it@example.com" }
            .collect { println(it) }
    }
}

private fun someDataFromSuspendFunction(): String {
    return "Some Username"
}

private fun fibonacciFlowCase() {
    runBlocking {
        println("Первые 10 числе последовательности Фибоначчи: ")
        fibonacciFlow().take(10).collect { value ->
            print("$value ")
        }
        println()
    }
    runBlocking {
        println("Сумма первых 10 чисел последовательности Фибоначчи: ")
        val sum = fibonacciFlow()
            .take(10)
            .fold(0L) { acc, value -> acc + value }
        println(sum)
    }
}

private fun fibonacciFlow(): Flow<Long> = flow {
    var a = 0L
    emit(a)
    var b = 1L
    emit(b)
    while (true) {
        val next = a + b
        emit(next)
        a = b
        b = next
    }
}

private fun selectAndChannelsCase() {
    runBlocking {
        val channel1 = Channel<String>()
        val channel2 = Channel<String>()

        val senderJob1 = launch {
            delay(500)
            channel1.send("Сообщение из канала 1")
        }
        val senderJob2 = launch {
            delay(300)
            channel2.send("Сообщение из канала 2")
        }

        val result = select {
            channel1.onReceive { value ->
                "Получено из channel 1: $value"
            }
            channel2.onReceive { value ->
                "Получено из channel 2: $value"
            }
        }
        println(result)

        senderJob1.cancelAndJoin()
        senderJob2.cancelAndJoin()

        channel1.close()
        channel2.close()
    }
}

private fun fanInFanOutCase() {
    runBlocking {
        val notificationChannel = Channel<String>()

        launchSender("Дядя Федор", "Я живу хорошо. Просто замечательно.", notificationChannel)
        launchSender("Пес Шарик", "А на днях я линять начал. Старая шерсть с меня сыплется — хоть в дом не заходи. Зато новая растет — чистая, шелковистая!", notificationChannel)
        launchSender("Кот Матроскин", "Здоровье-то у меня не очень: то лапы ломит, то хвост отваливается.", notificationChannel)

        launchReceiver("Мама Римма", notificationChannel)
        launchReceiver("Папа Дима", notificationChannel)

        delay(3000)
        notificationChannel.close()
    }
}

fun CoroutineScope.launchSender(senderName: String, message: String, channel: Channel<String>) = launch {
    delay((200..500).random().toLong())
    println("$senderName отправляет сообщение: \"$message\"")
    channel.send(message)
}

fun CoroutineScope.launchReceiver(receiverName: String, channel: Channel<String>) = launch {
    for (notification in channel) {
        delay((50..300).random().toLong())
        println("$receiverName получает сообщение: \"$notification\"")
    }
}

@OptIn(ExperimentalCoroutinesApi::class)
private fun channelCapacityExamplesCase() {
    println("Пример 1. Канал UNLIMITED. Неограниченный размер буфера.")
    runBlocking {
        produce(capacity = Channel.UNLIMITED) {
            for (i in 1..5) {
                send(i)
                println("Отправитель отправляет сообщение: $i")
            }
        }
    }
    println("\nПример 2. Канал BUFFERED. По умолчания - 64, можно задать размер буфера через JVM OPTIONS.")
    runBlocking {
        val channel = produce(capacity = Channel.BUFFERED) {
            for (i in 1..65) {
                send(i)
                println("Отправитель отправляет сообщение: $i")
            }
        }
        delay(1000)
        channel.consumeEach { println("Получаем сообщение $it") }
    }
    println("\nПример 3. Канал BUFFERED. Размер 2, можно задать поведение при переполнении.")
    runBlocking {
        val bufferedSuspendChannel = Channel<Int>(
            capacity = 2,
            onBufferOverflow = BufferOverflow.DROP_OLDEST,
            onUndeliveredElement = { element ->
                println("Элемент $element не доставлен!")
            }
        )
        launch {
            repeat(5) { i ->
                println("Отправитель пытается отправить: $i")
                bufferedSuspendChannel.send(i)
                println("Отправитель успешно отправил: $i")
            }
            bufferedSuspendChannel.close()
        }
        launch {
            for (i in bufferedSuspendChannel) {
                delay(500)
                println("Получатель получил: $i")
            }
        }.join()
    }
    println("\nПример 4. Канал RENDEZVOUS. По умолчанию - 0. Не отправит сообщение, пока не появится получатель.")
    runBlocking {
        val rendezvousChannel = Channel<Int>(Channel.RENDEZVOUS)
        launch {
            repeat(3) { i ->
                println("Отправитель пытается отправить: $i")
                rendezvousChannel.send(i)
                println("Отправитель успешно отправил: $i")
            }
            rendezvousChannel.close()
        }
        launch {
            for (i in rendezvousChannel) {
                delay(500)
                println("Получатель получил: $i")
            }
        }.join()
    }
    println("\nПример 5. Канал CONFLATED. По умолчанию - 1. Сообщения перезаписываются при переполнении буфера.")
    runBlocking {
        val channel = produce(capacity = Channel.CONFLATED) {
            for (i in 1..3) {
                send(i)
                println("Отправитель отправляет сообщение: $i")
            }
        }
        delay(1000)
        channel.consumeEach { println("Получатель получает: $it") }
    }
}

sealed class Message
data class SimpleMessage(val text: String): Message()
data object Stop : Message()

@OptIn(ObsoleteCoroutinesApi::class)
fun CoroutineScope.messageActor() = actor<Message> {
    for (msg in channel) {
        when (msg) {
            is SimpleMessage -> println("Обрабатываем сообщение: ${msg.text}")
            Stop -> {
                println("Остановка актора")
                break
            }
        }
    }
}

private fun actorAsAnExampleOfMailboxChannelCase() {
    runBlocking {
        val actor = messageActor()
        actor.send(SimpleMessage("Hello!"))
        actor.send(SimpleMessage("What's up?!"))
        actor.send(SimpleMessage("This is an actor example."))
        actor.send(Stop)
    }
}



private fun produceAsAProducerCase() {
    runBlocking {
        val numbersChannel = produceNumbers()
        numbersChannel.consumeEach { number -> println(number) }
        println("The end!")
    }
}

@OptIn(ExperimentalCoroutinesApi::class)
fun CoroutineScope.produceNumbers() = produce {
    for (i in 1..5) {
        send(i)
    }
}

private fun channelDividedIntoSendAndReceiveChannelCase() {
    runBlocking {
        val notificationCount = 5
        val channel = Channel<String>()
        val sendChannel: SendChannel<String> = channel
        val receiveChannel: ReceiveChannel<String> = channel
        launch {
            sendNotifications(sendChannel, notificationCount)
            sendChannel.close()
        }
        launch {
            receiveChannel.consumeEach { notification ->
                println("Обрабатываем уведомление: $notification")
            }
        }
    }
}

private fun channelSendReceiveWithConsumeEachOnReceiverCase() {
    runBlocking {
        val notificationCount = 5
        val notificationChannel = Channel<String>()
        launch {
            sendNotifications(notificationChannel, notificationCount)
            notificationChannel.close()
        }
        launch {
            notificationChannel.consumeEach { notification ->
                println("Обрабатываем уведомление: $notification")
            }
        }
    }
}

private suspend fun sendNotifications(notificationChannel: SendChannel<String>, notificationCount: Int) {
    repeat(notificationCount) {
        delay(500)
        val notification = "Уведомление ${it + 1}"
        println("Создано уведомление: $notification")
        notificationChannel.send(notification)
    }
}

private fun channelSendReceiveWithForOnReceiverCase() {
    runBlocking {
        val notificationCount = 5
        val notificationChannel = Channel<String>()
        launch {
            sendNotifications(notificationChannel, notificationCount)
        }
        launch {
            for (notification in notificationChannel) {
                println("Обрабатываем уведомление: $notification")
            }
        }
    }
}

private fun channelSenReceiveCase() {
    runBlocking {
        val notificationCount = 5
        val notificationChannel = Channel<String>()
        launch {
            sendNotifications(notificationChannel, notificationCount)
        }
        launch {
            repeat(notificationCount) {
                val notification = notificationChannel.receive()
                println("Обрабатываем уведомление: $notification")
            }
        }
    }
}

private fun invokeWithDescription(description: String, caseLogic: ()-> Unit) {
    println(description)
    caseLogic.invoke()
}
