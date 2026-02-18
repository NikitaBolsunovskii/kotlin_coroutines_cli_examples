import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFails
import kotlin.test.assertFailsWith

suspend fun abc() {
    delay(10)
    10 / 0
}

class ArithmeticTest {
    @Test
    fun `Делить на ноль нельзя`() = runTest {
        assertFailsWith<ArithmeticException> {
            abc()
        }
    }
}

suspend fun throwError() {
    delay(10)
    throw IllegalArgumentException("Ошибка теста")
}

class CoroutineExceptionTest {

    @Test
    fun `You shall not pass`() {
        assertFails {
            runTest {
                val deferred = async {
                    throwError()
                }
                assertFailsWith<IllegalArgumentException> {
                    deferred.await()
                }
            }
        }
    }

    @Test
    fun `Проверка исключений`() = runTest {
        var caughtMessage: String? = null
        val job = launch {
            try {
                delay(10)
                throw IllegalStateException("Ошибка в launch")
            } catch (e: IllegalStateException) {
                caughtMessage = e.message
            }
        }
        job.join()  // дожидаемся завершения корутины
        assertEquals("Ошибка в launch", caughtMessage)
    }
}


