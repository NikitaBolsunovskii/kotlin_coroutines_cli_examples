# Kotlin Coroutines CLI Examples

This repository is a **Kotlin CLI application** focused on learning coroutines.  
It contains a large set of runnable examples built with **`kotlin.coroutines`** and **`kotlinx.coroutines`**.

## What This Project Is

- A console app with interactive menus (`Main.kt`) to launch coroutine scenarios.
- A study project for understanding async/concurrent programming in Kotlin.
The example set covers:
- `launch`, `async`, `runBlocking`, `coroutineScope`
- coroutine context and context composition
- cancellation and cancellation propagation
- exception handling (`CoroutineExceptionHandler`, `SupervisorJob`, `supervisorScope`)
- `Channel` producer/consumer patterns
- `Flow`, `SharedFlow`, `StateFlow`, buffering, backpressure, and transformations
- Includes `22` core coroutine cases and `18` Channel/Flow cases.

## CLI Modes

When you run the app, you can choose:

1. Basic coroutine scenarios (`CaseRunner` + `CaseLogicProvider`)
2. Channel/Flow scenarios (`ChannelFlowRunner`)

The examples are interactive and executed from the terminal as a CLI learning playground.

## Tech Stack

- Kotlin JVM (`2.3.0`)
- `kotlinx-coroutines-core` (`1.10.2`)
- `kotlinx-coroutines-test` (`1.10.2`)
- Gradle

## Project Structure

- `src/main/kotlin/Main.kt` - CLI entry point with scenario selection.
- `src/main/kotlin/runner/CaseLogicProvider.kt` - core coroutine examples.
- `src/main/kotlin/flow/ChannelFlowRunner.kt` - Channel/Flow examples.
- `src/test/kotlin/SomeCoroutinesTest.kt` - virtual-time and coroutine testing examples.
- `src/test/kotlin/CoroutinesExceptionsTest.kt` - exception-focused coroutine tests.

## Running

### Run tests

```bash
./gradlew test
```

### Run the CLI app

Use your IDE (run `Main.kt`) or execute the built classes from your local Kotlin/JVM setup.

## Learning Focus

This project is useful if you want to learn:

- coroutine basics in Kotlin
- structured concurrency
- channels and flows in practice
- coroutine testing with virtual time

## Keywords

`kotlin`, `coroutine`, `coroutines`, `kotlin.coroutines`, `kotlinx.coroutines`, `flow`, `channel`, `cli`, `example`, `examples`, `learn`, `learnm`, `tutorial`, `async`, `concurrency`
