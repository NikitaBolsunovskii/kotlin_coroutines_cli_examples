package ru.bolsco.runner

import kotlinx.coroutines.*
import kotlinx.coroutines.selects.*
import java.io.File
import java.util.concurrent.ConcurrentHashMap
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import kotlin.random.Random
import kotlin.system.measureTimeMillis
import kotlin.text.iterator

object CaseLogicProvider {

    fun Case.provide(): ()-> Unit {
        val logic = when (this) {
            Case.HELLO_BEAUTIFUL_WORLD -> ::helloBeautifulWorld
            Case.CHICHIKOV_MANILOV -> ::chichikovManilov
            Case.DEFERRED_SIMPLE -> ::deferredSimple
            Case.DEFERRED_WITH_SELECT -> ::deferredWithSelect
            Case.COROUTINES_SCOPES -> ::coroutinesScopesCase
            Case.GET_DATA_POSTS_ASYNC -> ::getDataPostsAsync
            Case.GLOBAL_SCOPE_ANTIPATTERN -> ::globalScopeAntipattern
            Case.COROUTINES_CONTEXT -> ::coroutinesContext
            Case.COROUTINES_CONTEXT_MODIFICATION -> ::coroutinesContextModification
            Case.CONSTRUCT_COROUTINE_CONTEXT -> ::constructCoroutineContext
            Case.MULTIPLY_MATRICES -> ::multiplyMatricesCase
            Case.READ_FILE -> ::readFileCase
            Case.JOB_STATES -> ::jobSatesCase
            Case.SEPARATE_COROUTINE_HIERARCHY -> ::separateCoroutineHierarchy
            Case.WHEN_INLINE_IS_USEFUL -> ::whenInlineIsUsefulCase
            Case.WHEN_INLINE_IS_USEFUL_REIFIED -> ::whenInlineIsUsefulReifiedCase
            Case.COROUTINE_CANCELLATION -> ::coroutineCancellationCase
            Case.WAITING_FOR_DESCENDANTS -> ::waitingForDescendantsCase
            Case.CANCELLATION_PROPAGATION_THROUGH_COROUTINE_HIERARCHY -> :: cancellationPropagationCase
            Case.EXCEPTION_HANDLING_IN_COROUTINES -> ::exceptionHandlingInCoroutinesCase
            Case.SUPERVISOR_JOB_AND_SUPERVISOR_SCOPE -> ::supervisorJobAndScopeCase
            Case.COROUTINE_EXCEPTION_HANDLER -> ::coroutineExceptionHandlerCase

        }
        return logic
    }

    enum class Case {
        HELLO_BEAUTIFUL_WORLD,
        CHICHIKOV_MANILOV,
        DEFERRED_SIMPLE,
        DEFERRED_WITH_SELECT,
        COROUTINES_SCOPES,
        GET_DATA_POSTS_ASYNC,
        GLOBAL_SCOPE_ANTIPATTERN,
        COROUTINES_CONTEXT,
        COROUTINES_CONTEXT_MODIFICATION,
        CONSTRUCT_COROUTINE_CONTEXT,
        MULTIPLY_MATRICES,
        READ_FILE,
        JOB_STATES,
        SEPARATE_COROUTINE_HIERARCHY,
        WHEN_INLINE_IS_USEFUL,
        WHEN_INLINE_IS_USEFUL_REIFIED,
        COROUTINE_CANCELLATION,
        WAITING_FOR_DESCENDANTS,
        CANCELLATION_PROPAGATION_THROUGH_COROUTINE_HIERARCHY,
        EXCEPTION_HANDLING_IN_COROUTINES,
        SUPERVISOR_JOB_AND_SUPERVISOR_SCOPE,
        COROUTINE_EXCEPTION_HANDLER,
    }

}

private fun coroutineExceptionHandlerCase() {
    runBlocking {
        val handler = CoroutineExceptionHandler { _, exception ->
            println("CoroutineExceptionHandler caught: ${exception.message}")
        }
        val handlerScope = CoroutineScope(Dispatchers.Default + handler)
        handlerScope.launch {
            throw RuntimeException("'Some error during coroutine execution.'")
        }
        delay(1000)
    }
}

private fun supervisorJobAndScopeCase() {

    println()
    println("1. Пример создания supervisorScope")
    runBlocking {
        println("Родительский Job: ${coroutineContext[Job]}")

        supervisorScope {
            println("Job в supervisorScope: ${coroutineContext[Job]}")
        }
    }

    println()
    println("2. Пример создания supervisorScope и связи с родительской Job")
    runBlocking {
        val parentJob = launch {
            supervisorScope {
                launch {
                    try {
                        println("Дочерняя корутина внутри supervisorScope запущена")
                        delay(2000)
                        println("Дочерняя корутина завершена")
                    } catch (e: CancellationException) {
                        println("Дочерняя корутина отменена: ${e.message}")
                    }
                }
            }
        }

        delay(1000)
        println("Отмена родительской корутины")
        parentJob.cancelAndJoin()
    }

    println()
    println("3. Пример распространения (точнее НЕ распространения) отмены после исключения в одной из корутин в иерархии когда используется SupervisorJob.")
    try {
        runBlocking {
            val myScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
            val parentA = myScope.launch {
                println("Корутина A запущена")

                val childBB = myScope.launch {
                    println("Корутина BB запущена")
                    delay(500)
                    println("Корутина BB выбрасывает исключение")
                    throw RuntimeException("Ошибка в корутине BB")
                }

                val childCC = myScope.launch {
                    try {
                        println("Корутина CC запущена")
                        delay(1000)
                        println("Корутина CC завершена")
                    } catch (e: CancellationException) {
                        println("Корутина CC отменена: ${e.message}")
                        throw e
                    }
                }

                val childDD = myScope.launch {
                    try {
                        println("Корутина DD запущена")
                        val childFFF = myScope.launch {
                            try {
                                println("Корутина FFF запущена")
                                delay(1000)
                                println("Корутина FFF завершена")
                            } catch (e: CancellationException) {
                                println("Корутина FFF отменена: ${e.message}")
                                throw e
                            }
                        }
                        val childGGG = myScope.launch {
                            try {
                                println("Корутина GGG запущена")
                                delay(1000)
                                println("Корутина GGG завершена")
                            } catch (e: CancellationException) {
                                println("Корутина GGG отменена: ${e.message}")
                                throw e
                            }
                        }
                        childFFF.join()
                        childGGG.join()
                        println("Корутина DD завершена")
                    } catch (e: CancellationException) {
                        println("Корутина DD отменена: ${e.message}")
                        throw e
                    }
                }

                val grandchildEEE = myScope.launch {
                    try {
                        println("Корутина EEE запущена")
                        delay(1000)
                        println("Корутина EEE завершена")
                    } catch (e: CancellationException) {
                        println("Корутина EEE отменена: ${e.message}")
                        throw e
                    }
                }

                try {
                    delay(1000)
                    println("Корутина A завершена")
                } catch (e: CancellationException) {
                    println("Корутина A отменена: ${e.message}")
                    throw e
                }
            }

            try {
                parentA.join()
            } catch (e: Exception) {
                println("runBlocking поймал отмену: ${e.message}")
            }
        }
    } catch (e: Exception) {
        println("runBlocking выбросил исключение: ${e.message}")
    }
}

private fun exceptionHandlingInCoroutinesCase() {

    println()
    println("1. Пример антипаттерна. Исключение в самой корутине прячется, и если бы это была дочерняя корутина, родительская корутина не узнала бы об этом.")
    runBlocking {
        launch {
            try {
                println("Корутина запущена")
                throw RuntimeException("Ошибка в корутине")
            } catch (e: Exception) {
                println("Исключение перехвачено внутри корутины: ${e.message}")
            }
        }
    }
    println()
    println("2. Пример антипаттерна. То же самое, но используя onFailure")
    runBlocking {
        launch {
            runCatching {
                println("Корутина запущена")
                throw RuntimeException("Ошибка в корутине")
            }.onFailure { e ->
                println("Исключение перехвачено внутри корутины: ${e.message}")
            }
        }
    }

    println()
    println("3. Пример обработки CancellationException в родительской корутине.")
    try {
        runBlocking {
            val parent = launch {
                println("Parent coroutine started...")
                val child = launch {
                    println("Child coroutine started...")
                    delay(500)
                    println("Child coroutine throws an exception...")
                    throw RuntimeException("Exception in child coroutine!")
                }

                try {
                    child.join()
                    println("Parent coroutine finished.")
                } catch (e: CancellationException) {
                    println("Parent coroutine caught the exception: ${e.message} | ${e.cause?.message}")
                    throw e
                }

            }

            try {
                parent.join()
            } catch (e: CancellationException) {
                println("runBlocking caught the exception: ${e.message}")
            }

        }
    } catch (e: Exception) {
        println("run Blocking has thrown the exception: ${e.message} | ${e.cause?.message}")
    }

    println()
    println("4. Пример с async. Исключение будет храниться в результате Deferred<T>, и будет совпадать с выброшенным исключением.")
    try {
        runBlocking {
            val parent = async {
                println("Родительская корутина запущена")
                val child = async {
                    println("Дочерняя корутина запущена")
                    delay(500)
                    println("Дочерняя корутина выбрасывает исключение")
                    throw RuntimeException("Ошибка в дочерней корутине")
                }
                try {
                    child.await()
                    println("Родительская корутина завершена")
                } catch (e: RuntimeException) {
                    println("Родительская корутина отменена: ${e.message}")
                    throw e
                }
            }

            try {
                parent.await()
            } catch (e: RuntimeException) {
                println("runBlocking поймал отмену: ${e.message}")
            }
        }
    } catch (e: Exception) {
        println("run Blocking has thrown the exception: ${e.message} | ${e.cause?.message}")
    }

    println()
    println("5. Пример с обработкой исключений корутины созданной через coroutineScope")
    runBlocking {
        try {
            coroutineScope {
                launch {
                    println("Coroutine 1 started...")
                    delay(300)
                    println("Coroutine 1 throws...")
                    throw RuntimeException("Exception in coroutine 1!")
                }
                launch {
                    try {
                        println("Coroutine 2 started...")
                        delay(1000)
                        println("Coroutine 2 finished...")
                    } catch (e: CancellationException) {
                        println("Coroutine 2 cancelled: ${e.message}")
                    }
                }
            }
        } catch (e: Exception) {
            println("coroutineScope выбросил исключение: ${e.message}")
        }
    }

    println()
    println("6. Пример распространения отмены после исключения в одной из корутин в иерархии.")
    try {
        runBlocking {
            val parentA = launch {
                println("Корутина A запущена")

                val childBB = launch {
                    println("Корутина BB запущена")
                    delay(500)
                    println("Корутина BB выбрасывает исключение")
                    throw RuntimeException("Ошибка в корутине BB")
                }

                val childCC = launch {
                    try {
                        println("Корутина CC запущена")
                        delay(1000)
                        println("Корутина CC завершена")
                    } catch (e: CancellationException) {
                        println("Корутина CC отменена: ${e.message}")
                        throw e
                    }
                }

                val childDD = launch {
                    try {
                        println("Корутина DD запущена")
                        val childFFF = launch {
                            try {
                                println("Корутина FFF запущена")
                                delay(1000)
                                println("Корутина FFF завершена")
                            } catch (e: CancellationException) {
                                println("Корутина FFF отменена: ${e.message}")
                                throw e
                            }
                        }
                        val childGGG = launch {
                            try {
                                println("Корутина GGG запущена")
                                delay(1000)
                                println("Корутина GGG завершена")
                            } catch (e: CancellationException) {
                                println("Корутина GGG отменена: ${e.message}")
                                throw e
                            }
                        }
                        childFFF.join()
                        childGGG.join()
                        println("Корутина DD завершена")
                    } catch (e: CancellationException) {
                        println("Корутина DD отменена: ${e.message}")
                        throw e
                    }
                }

                val grandchildEEE = launch {
                    try {
                        println("Корутина EEE запущена")
                        delay(1000)
                        println("Корутина EEE завершена")
                    } catch (e: CancellationException) {
                        println("Корутина EEE отменена: ${e.message}")
                        throw e
                    }
                }

                try {
                    delay(1000)
                    println("Корутина A завершена")
                } catch (e: CancellationException) {
                    println("Корутина A отменена: ${e.message}")
                    throw e
                }
            }

            try {
                parentA.join()
            } catch (e: Exception) {
                println("runBlocking поймал отмену: ${e.message}")
            }
        }
    } catch (e: Exception) {
        println("runBlocking выбросил исключение: ${e.message}")
    }
}

private fun cancellationPropagationCase() {
    println("1. Пример отмены иерархии корутин вниз (от родителя к потомкам)")
    runBlocking {
        val parent = launch {
            val childOne = launch {
                try {
                    println("Дочерняя корутина 1 запущена")
                    delay(1000)
                    println("Дочерняя корутина 1 завершена")
                } catch(e: CancellationException) {
                    println("Дочерняя корутина 1 отменена по причине: ${e.message}")
                    throw e  // Перевыбрасываем, чтобы отмена корректно распространилась по иерархии
                } finally {
                    println("Блок finally для дочерней корутины 1")
                }
            }
            val childTwo = launch {
                try {
                    println("Дочерняя корутина 2 запущена")
                    delay(1000)
                    println("Дочерняя корутина 2 завершена")
                } catch(e: CancellationException) {
                    println("Дочерняя корутина 2 отменена по причине: ${e.message}")
                    throw e
                } finally {
                    println("Блок finally для дочерней корутины 2")
                }
            }

            delay(500)
            val message = "Отмена родительской корутины"
            println(message)
            cancel(message)
        }
    }

    println("2. Пример отмены иерархии только дочерних корутин")
    runBlocking {
        val parent = launch {
            val childOne = launch {
                try {
                    println("Дочерняя корутина 1 запущена")
                    delay(1000)
                    println("Дочерняя корутина 1 завершена")
                } catch(e: CancellationException) {
                    println("Дочерняя корутина 1 отменена по причине: ${e.message}")
                    throw e  // Перевыбрасываем, чтобы отмена корректно распространилась по иерархии
                } finally {
                    println("Блок finally для дочерней корутины 1")
                }
            }
            val childTwo = launch {
                try {
                    println("Дочерняя корутина 2 запущена")
                    delay(1000)
                    println("Дочерняя корутина 2 завершена")
                } catch(e: CancellationException) {
                    println("Дочерняя корутина 2 отменена по причине: ${e.message}")
                    throw e
                } finally {
                    println("Блок finally для дочерней корутины 2")
                }
            }

            delay(500)
            coroutineContext.cancelChildren()
        }
    }

    println("3. Пример когда дочерняя корутина появляется уже после отмены родительской (сразу Cancelled)")
    runBlocking {
        val parentJob = Job()

        val child1 = launch(parentJob) {
            println("Дочерняя корутина 1 запущена")
            delay(500)
            println("Дочерняя корутина 1 завершена")
        }
        child1.join()

        println("Отмена родительского Job")
        parentJob.cancel()
        println("parentJob: isCancelled = ${parentJob.isCancelled}")

        val child2 = launch(parentJob) {
            println("Дочерняя корутина 2 запущена")
            delay(500)
            println("Дочерняя корутина 2 завершена")
        }
        child2.join()

        println("child2: isCancelled = ${child2.isCancelled}")
    }
}

private fun waitingForDescendantsCase() {

    println("Пример 1 ожидания потомков для coroutineScope: не отдает управление и ждёт завершения потомков")
    runBlocking {
        coroutineScope {
            val scopeJob = coroutineContext[Job]!!
            scopeJob.invokeOnCompletion {
                println("scopeJob дождался завершения своих потомков: isCompleted = ${scopeJob.isCompleted}")
            }

            launch { delay(300); println("Дочерняя (из coroutineScope) корутина 1 завершена") }
            launch { delay(400); println("Дочерняя (из coroutineScope) корутина 2 завершена") }
            launch { delay(500); println("Дочерняя (из coroutineScope) корутина 3 завершена") }

            println("Внутри coroutineScope: scopeJob.isActive = ${scopeJob.isActive}, scopeJob.isCompleted = ${scopeJob.isCompleted}")
        }
        println("Завершение runBlocking")
    }

    println()
    println("Пример 2 ожидания потомков для launch: отдает управление и ждёт завершения потомков, поэтому добавлен join")
    runBlocking {
        val job = launch {
            val scopeJob = coroutineContext[Job]!!
            scopeJob.invokeOnCompletion {
                println("launch дождался завершения своих потомков: isCompleted = ${scopeJob.isCompleted}")
            }

            launch { delay(300); println("Дочерняя (из launch) корутина 1 завершена") }
            launch { delay(400); println("Дочерняя (из launch) корутина 2 завершена") }
            launch { delay(500); println("Дочерняя (из launch) корутина 3 завершена") }

            println("Внутри launch: scopeJob.isActive = ${scopeJob.isActive}, scopeJob.isCompleted = ${scopeJob.isCompleted}")
        }
        job.join()
        println("Завершение runBlocking")
    }

    println()
    println("Пример 3 ожидания потомков для async: точка синхронизации - await (в отличие от join у launch)")
    runBlocking {
        // Запускаем дочерние корутины через async, каждая возвращает случайное число
        val deferred1 = async {
            delay(300)
            val num = Random.nextInt(1, 101)
            println("Дочерняя корутина 1 завершена: $num")
            num
        }
        val deferred2 = async {
            delay(400)
            val num = Random.nextInt(1, 101)
            println("Дочерняя корутина 2 завершена: $num")
            num
        }
        val deferred3 = async {
            delay(500)
            val num = Random.nextInt(1, 101)
            println("Дочерняя корутина 3 завершена: $num")
            num
        }

        // Ожидаем завершения всех дочерних корутин и получаем их результаты
        val result1 = deferred1.await()
        val result2 = deferred2.await()
        val result3 = deferred3.await()

        val sum = result1 + result2 + result3
        println("Сумма чисел: $sum")
    }

    println()
    println("Пример 4 ожидания потомков для async когда их много : точка синхронизации - awaitAll")
    multiplyMatricesCase()

    println()
    println("Пример 5 ожидания потомков для отдельного Job: даже после выполнения кода потомков не переходит в isCompleted=true")
    println("Поэтому в конце завершаем его явно.")

    runBlocking {
        val bigJob = Job()
        bigJob.invokeOnCompletion {
            println("bigJob перешел в состояние Completed: isCompleted = ${bigJob.isCompleted}")
        }

        val scope = CoroutineScope(bigJob)
        val child = scope.launch {
            launch { delay(300); println("Дочерняя корутина 1 завершена") }
            launch { delay(400); println("Дочерняя корутина 2 завершена") }
            launch { delay(500); println("Дочерняя корутина 3 завершена") }
        }
        child.join()
        println("После завершения launch: bigJob.isActive = ${bigJob.isActive}, bigJob.isCompleted = ${bigJob.isCompleted}")
        println("Завершение runBlocking")
        bigJob.complete()
    }

}

private fun coroutineCancellationCase() {

    suspend fun heavyCalculation() = withContext(Dispatchers.Default) {
        repeat(100) { i ->
            yield() // точка приостановки
            println("Шаг: $i")
            Thread.sleep(10)
        }
    }

    suspend fun heavyCalculationWithCancellationCheck1() = withContext(Dispatchers.Default) {
        repeat(100) { i ->
            if (coroutineContext[Job]?.isActive != true) {
                println("Поймали отмену")
                return@withContext
            }
            println("Шаг: $i")
            Thread.sleep(10)
        }
    }

    suspend fun heavyCalculationWithCancellationCheck2() = withContext(Dispatchers.Default) {
        repeat(100) { i ->
            if (!isActive) {
                println("Поймали отмену")
                return@withContext
            }
            println("Шаг: $i")
            Thread.sleep(10)
        }
    }

    suspend fun heavyCalculationWithCancellationCheck3() = withContext(Dispatchers.Default) {
        repeat(100) { i ->
            ensureActive()
            println("Шаг: $i")
            Thread.sleep(10)
        }
    }

    runBlocking {
        println("Начинаем корутину 1")
        val job = launch {
            heavyCalculation()
        }
        delay(50)
        println("Отменяем корутину 1 через отмену job")
        job.cancel()
    }

    runBlocking {
        val scope = CoroutineScope(EmptyCoroutineContext)
        println("Начинаем корутину 2")
        scope.launch {
            heavyCalculation()
        }
        delay(50)
        println("Отменяем корутину 2 через отмену scope")
        scope.cancel()
    }

    runBlocking {
        println("Начинаем корутину 3 c отменой")
        val job = launch { heavyCalculationWithCancellationCheck1() }
        delay(50)
        println("Отменяем корутину 3 c отменой")
        job.cancel()
    }
    runBlocking {
        println("Начинаем корутину 4 c отменой")
        val job = launch { heavyCalculationWithCancellationCheck2() }
        delay(50)
        println("Отменяем корутину 4 c отменой")
        job.cancel()
    }
    runBlocking {
        println("Начинаем корутину 5 c отменой")
        val job = launch { heavyCalculationWithCancellationCheck3() }
        delay(50)
        println("Отменяем корутину 5 c отменой")
        job.cancel()
    }
}

@Suppress("UNCHECKED_CAST")
private fun <T : Any> List<Any>.filterByClass(`class`: Class<T>): List<T> {
    val result = mutableListOf<T>()
    for (item in this) {
        if (`class`.isInstance(item)) {
            result.add(item as T)
        }
    }
    return result
}

private inline fun <reified T : Any> List<Any>.filterByReified(): List<T> {
    val result = mutableListOf<T>()
    for (item in this) {
        if (item is T) {
            result.add(item)
        }
    }
    return result
}

private fun whenInlineIsUsefulReifiedCase() {
    class MyClass

    val list: MutableList<Any> = mutableListOf()
    repeat(1000) { list.add(MyClass()) }
    repeat(1000) { list.add(10000) }
    list.shuffle()

    runBlocking {
        launch {
            val time = measureTimeMillis {
                for (i in 1..10000) {
                    list.filterByClass(MyClass::class.java)
                }
            }
            println("Фильтрация без reified заняла: $time ms")
        }
        launch {
            val time = measureTimeMillis {
                for (i in 1..10000) {
                    list.filterByReified<MyClass>()
                }
            }
            println("Фильтрация c reified заняла: $time ms")
        }
    }

}

private fun whenInlineIsUsefulCase() {

    class Example {

        fun someWork(action: () -> Unit) {
            action()
        }

        inline fun someWorkInlined(action: () -> Unit) {
            action()
        }
    }

    runBlocking {
        launch {
            val a = 1
            val b = 2
            val example = Example()
            val time = measureTimeMillis {
                for (i in 1..1000000000) {
                    example.someWork { a * b }
                }
            }
            println("Без inline заняло: $time ms")
        }
        launch {
            val a = 1
            val b = 2
            val example = Example()
            val time = measureTimeMillis {
                for (i in 1..1000000000) {
                    example.someWorkInlined { a * b }
                }
            }
            println("Inline заняло: $time ms")
        }
    }
}

private fun separateCoroutineHierarchy() {
    val separateCoroutineScope = CoroutineScope(Job())
    val jobLaunched = separateCoroutineScope.launch {
        println("Начинается корутина без возвращаемого результата в отдельном скоупе")
        println(coroutineContext[Job])
        delay(500)
        println("Завершается корутина без возвращаемого результата в отдельном скоупе")
    }
    val jobDeferred = separateCoroutineScope.async {
        println("Начинается корутина c результатом в отдельной скоупе")
        println(coroutineContext[Job])
        delay(500)
        println("Завершается корутина с результатом в отдельной скоупе")
        1000L
    }
    // Без этого блока мы можем не увидеть окончаний выполнения корутин созданных в отдельном дереве корутин.
    runBlocking {
        jobLaunched.join()
        val result = jobDeferred.await()
        println("Корутина вернула результат: $result")
    }
}

private fun jobSatesCase() = runBlocking {

    fun jobState(job: Job): String {
        val active = job.isActive
        val cancelled = job.isCancelled
        val completed = job.isCompleted

        return when {
            !active && !completed && !cancelled -> "New"
            active && !completed && !cancelled -> "Active / Completing"
            !active && completed && !cancelled -> "Completed"
            !active && !completed && cancelled -> "Cancelling"
            !active && completed && cancelled -> "Cancelled"
            else -> "Невероятно, но факт! (isActive=$active, isCompleted=$completed, isCancelled=$cancelled)"
        }
    }

    println("Состояния для job которая отменяется в процессе выполнения.")
    val jobToCancel = launch(start = CoroutineStart.LAZY) {
        delay(2000)
    }

    println("1) После создания: ${jobState(jobToCancel)}")

    jobToCancel.start()
    println("2) После запуска: ${jobState(jobToCancel)}")

    delay(500)
    println("3) Во время выполнения: ${jobState(jobToCancel)}")

    jobToCancel.cancel()
    println("4) После отмены: ${jobState(jobToCancel)}")

    jobToCancel.join()
    println("5) После join(): ${jobState(jobToCancel)}")

    println("Состояния для job которая не отменяется.")
    val jobToComplete = launch(start = CoroutineStart.LAZY) {
        delay(2000)
    }

    println("1) После создания: ${jobState(jobToComplete)}")

    jobToComplete.start()
    println("2) После запуска: ${jobState(jobToComplete)}")

    delay(500)
    println("3) Во время выполнения: ${jobState(jobToComplete)}")

    jobToComplete.join()
    println("4) После join(): ${jobState(jobToComplete)}")


}

private fun readFileCase() {

    fun blockingIORead(file: File): Int {
        var totalBytes = 0
        file.inputStream().use { input ->
            val buffer = ByteArray(1024)
            while (true) {
                val bytesRead = input.read(buffer)
                if (bytesRead == -1) break
                totalBytes += bytesRead
                Thread.sleep(10)
            }
        }
        return totalBytes
    }

    runBlocking {
        val tempFile = File.createTempFile("largefile", ".txt")
        tempFile.writeText("Lorem ipsum dolor sit amet, consectetur adipiscing elit.\n".repeat(100000))
        println("Временный файл создан в: ${tempFile.absolutePath}")

        val threadsIO = ConcurrentHashMap.newKeySet<String>()
        val threadsDefault = ConcurrentHashMap.newKeySet<String>()

        val ioTime = measureTimeMillis {
            val jobs = (1..10).map {
                val dispatcher = Dispatchers.IO
                async(dispatcher) {
                    threadsIO.add(Thread.currentThread().name)
                    blockingIORead(tempFile)
                }
            }
            jobs.awaitAll()
        }

        val defaultTime = measureTimeMillis {
            val jobs = (1..10).map {
                val dispatcher = Dispatchers.Default
                async(dispatcher) {
                    threadsDefault.add(Thread.currentThread().name)
                    blockingIORead(tempFile)
                }
            }
            jobs.awaitAll()
        }

        println("Dispatchers.IO: время = $ioTime мс, число потоков = ${threadsIO.size}")
        println("Dispatchers.Default: время = $defaultTime мс, число потоков = ${threadsDefault.size}")

        tempFile.deleteOnExit()
    }

}

private fun multiplyMatricesCase() {

    suspend fun multiplyMatrices(
        matrixA: Array<IntArray>,
        matrixB: Array<IntArray>
    ): Array<IntArray> = coroutineScope {

        val dispatcher = Dispatchers.Default.limitedParallelism(3)

        val m = matrixA.size
        val n = matrixB[0].size
        val result = Array(m) { IntArray(n) }

        val jobs = (0 until m).map { row ->
            async(dispatcher) {
                println("Обработка строки #$row на потоке ${Thread.currentThread().name}")
                for (col in 0 until n) {
                    var sum = 0
                    for (k in 0 until matrixA[row].size) {
                        sum += matrixA[row][k] * matrixB[k][col]
                    }
                    result[row][col] = sum
                }
            }
        }
        jobs.awaitAll()
        result
    }

    runBlocking {
        val cores = Runtime.getRuntime().availableProcessors()
        println("Доступных ядер: $cores")

        // размеры матриц: A[m x k] и B[k x n]
        val m = 30
        val k = 20
        val n = 10
        val matrixA = Array(m) { IntArray(k) { Random.nextInt(1, 101) } }
        val matrixB = Array(k) { IntArray(n) { Random.nextInt(1, 101) } }

        val result: Array<IntArray>
        val time = measureTimeMillis {
            result = multiplyMatrices(matrixA, matrixB)
        }

        println("Выполнено за $time мс")

        for (row in result) {
            println(row.joinToString(separator = " "))
        }
    }
}

private fun constructCoroutineContext() {

    println("Example 1.")
    val myScope = CoroutineScope(Dispatchers.IO + CoroutineName("My coroutine 1"))
    myScope.launch {
        println(coroutineContext)
    }
    Thread.sleep(100)

    println("Example 2.")
    runBlocking {
        launch(Dispatchers.IO + CoroutineName("My coroutine 2")) {
            println(coroutineContext)
        }
    }

    println("Example 3.")
    runBlocking {
        withContext(Dispatchers.IO + CoroutineName("My coroutine 3")) {
            println(coroutineContext)
        }
    }

    println("Example 4.")
    runBlocking(Dispatchers.IO + CoroutineName("My Blocking Coroutine 4")) {
        println(coroutineContext)
    }
}

private fun coroutinesContextModification() {
    println()
    println("Сборка контекста и вычитания ключа")
    runBlocking {
        val context: CoroutineContext = Dispatchers.Default + CoroutineName("MyCoroutine") + Job()
        println("Собранный контекст: $context")
        val contextWithoutName: CoroutineContext = context.minusKey(CoroutineName)
        println("Контекст за вычетом ключа 'CoroutineName': $contextWithoutName")
    }
    println()
    println("Сборка контекста и замена ключа")
    runBlocking {
        val context: CoroutineContext = Dispatchers.Default + CoroutineName("MyCoroutine") + Job()
        println("Собранный контекст: $context")
        val newContext: CoroutineContext = context + CoroutineName("NewCoroutine")
        println("Контекст с заменой ключа 'CoroutineName': $newContext")
    }
    println()
    println("Суммирование разных контекстов.")
    runBlocking {
        val context1: CoroutineContext = Dispatchers.Default + CoroutineName("Coroutine #1") + Job()
        println("Context1: $context1")
        val context2: CoroutineContext = Dispatchers.IO + CoroutineName("Coroutine #2") + Job()
        println("Context2: $context2")
        val context3: CoroutineContext = Dispatchers.Main + CoroutineName("Coroutine #3") + Job()
        println("Context3: $context3")
        println("Sum of contexts: ${context1 + context2 + context3}")
    }
    println()
    println("Суммирование контекста с разным набором ключей:")
    runBlocking {
        val context1: CoroutineContext = Dispatchers.Default + Job()
        println("Context1: $context1")
        val context2: CoroutineContext = Dispatchers.IO + Job()
        println("Context2: $context2")
        val context3: CoroutineContext = Dispatchers.Main + CoroutineName("Coroutine #3") + Job()
        println("Context3: $context3")
        println("Sum of contexts: ${context1 + context2 + context3}")
    }
}

private fun coroutinesContext() {
    runBlocking {
        val context = coroutineContext
        val job = context[Job]
        println(job)
    }
}

@OptIn(DelicateCoroutinesApi::class)
private fun globalScopeAntipattern() {
    GlobalScope.launch {
        delay(1000)
        println("Hello, world!")
    }
    // заставим поток ждать завершения корутины, если этого не сделать, то программа завершится не дождавшись выполнения корутины.
    Thread.sleep(1500)
}

private fun getDataPostsAsync() {
    suspend fun fetchUserData() {
        delay(1000)
    }
    suspend fun fetchUserPosts() {
        delay(1000)
    }
    runBlocking {
        coroutineScope {
            val userDataDeferred = async { fetchUserData() }
            val userPostsDeferred = async { fetchUserPosts() }

            val userData = userDataDeferred.await()
            val userPosts = userPostsDeferred.await()
        }
    }
}

private fun coroutinesScopesCase() {
    val myScope = CoroutineScope(EmptyCoroutineContext)
    myScope.launch {
        delay(1000)
        println("Coroutine scope started")
    }
    Thread.sleep(1500)
}

private fun deferredWithSelect() {
    runBlocking {
        val deferred1 = async {
            delay(400)
            "Результат deferred1"
        }
        val deferred2 = async {
            delay(200)
            "Результат deferred2"
        }
        val result = select {
            deferred1.onAwait { result -> "Получено: $result" }
            deferred2.onAwait { result -> "Получено: $result" }
        }
        println(result)
    }
}


private fun deferredSimple() {
    runBlocking {
        val deferred1 = async {
            delay(1000)
            1
        }
        val deferred2 = async {
            delay(1000)
            2
        }
        val result = deferred1.await() + deferred2.await()
        println("Result: $result")
    }
}
private fun helloBeautifulWorld() {
    runBlocking {
        launch {
            val word = "beautiful"
            for (ch in word) {
                print("$ch ")
                delay(500)
            }
        }
        print("Hello, ")
        delay(5000)
        print("world!")
    }
}

private fun chichikovManilov() {
    runBlocking {
        // Корутина, имитирующая Чичикова
        launch {
            repeat(5) { step ->
                println("Чичиков, шаг $step: уступает дверь Манилову")
                yield() // уступает управление
            }
        }
        // Корутина, имитирующая Манилова
        launch {
            repeat(5) { step ->
                println("Манилов, шаг $step: уступает дверь Чичикову")
                yield() // уступает управление
            }
        }
    }
}