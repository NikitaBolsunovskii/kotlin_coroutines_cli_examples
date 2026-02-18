import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.TestCoroutineScheduler
import kotlinx.coroutines.test.UnconfinedTestDispatcher
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.currentTime
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals

class FirstTest {
    @OptIn(ExperimentalCoroutinesApi::class)
    @Test
    fun `Take your time`() = runTest {
        val startTime = currentTime
        delay(1000)
        val endTime = currentTime
        assertEquals(1000, endTime - startTime)
    }

    @OptIn(ExperimentalCoroutinesApi::class)
    @Test
    fun `Take your time with advanceTimeBy`() = runTest {
        val startTime = currentTime
        advanceTimeBy(1000)
        val endTime = currentTime
        assertEquals(1000, endTime - startTime)
    }

    @OptIn(ExperimentalCoroutinesApi::class)
    @Test
    fun `Hurry up`() = runTest {
        launch {
            delay(1)
            println("Задача 1 выполнена в виртуальное время: $currentTime")
        }
        launch {
            delay(2)
            println("Задача 2 выполнена в виртуальное время: $currentTime")
        }

        println("Перепрыгиваем на 2 мс")
        advanceTimeBy(2)

        println("И запускаем runCurrent()")
        runCurrent()
    }

    @OptIn(ExperimentalCoroutinesApi::class)
    @Test
    fun `The choice is yours, don't be late`() = runTest {
        println("Начальное виртуальное время: $currentTime")  // 0

        launch {
            delay(1)
            println("Задача 1 выполнена в виртуальное время: $currentTime")
        }

        launch {
            delay(2)
            println("Задача 2 выполнена в виртуальное время: $currentTime")
        }

        advanceUntilIdle()
    }

    @OptIn(ExperimentalCoroutinesApi::class)
    @Test
    fun `Complex virtual time behavior`() = runTest {
        launch {
            delay(500)
            println("Выполнена задача A")
        }
        launch {
            delay(1000)
            println("Выполнена задача B")
        }
        launch {
            delay(1500)
            println("Выполнена задача C")
        }
        advanceTimeBy(800)
        println("Виртуальное время $currentTime")

        advanceUntilIdle()
        println("Виртуальное время: $currentTime")
    }

    @OptIn(ExperimentalCoroutinesApi::class)
    @Test
    fun `Минуя все эти стенки, я могу пронзить пространство`() {
        val timeMachine1 = TestCoroutineScheduler()
        val timeMachine2 = TestCoroutineScheduler()

        val scope1 = TestScope(timeMachine1)
        val scope2 = TestScope(timeMachine2)
        var result1 = 0
        var result2 = 0

        scope1.launch {
            result1 = 1
            delay(100)
            result1 += 2
        }
        scope2.launch {
            result2 = 1
            delay(100)
            result2 += 2
        }
        timeMachine1.runCurrent()
        timeMachine2.runCurrent()

        assertEquals(1, result1)
        assertEquals(1, result2)

        timeMachine1.advanceTimeBy(100)
        timeMachine1.runCurrent()
        assertEquals(3, result1)
        assertEquals(1, result2)

        timeMachine2.advanceTimeBy(100)
        timeMachine2.runCurrent()
        assertEquals(3, result2)

    }

}

class MathSumTest {

    class Calculator {
        var sum = 0

        suspend fun addNumbers(numbers: List<Int>) {
            coroutineScope {
                numbers.forEach { number ->
                    launch {
                        delay(1)
                        sum += number
                    }
                }
            }
        }
    }

    @OptIn(ExperimentalCoroutinesApi::class)
    @Test
    fun `От перестановки слагаемых сумма не меняется`() = runTest(UnconfinedTestDispatcher()) {
        val calc = Calculator()
        calc.addNumbers(listOf(10, 20, 30))

        advanceUntilIdle()
        assertEquals(60, calc.sum, "Ожидаемая сумма: 60")
    }
}