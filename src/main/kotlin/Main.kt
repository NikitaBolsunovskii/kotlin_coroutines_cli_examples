package ru.bolsco

import ru.bolsco.common.InputProcessor
import ru.bolsco.runner.CaseRunner
import ru.bolsco.flow.ChannelFlowRunner

fun main() {
    println("Варианты запуска.")
    println("1. Базовый набор примеров технических сценариев (launch, async, scope, dispatcher и т.д.)")
    println("2. Примеры с Channel, Flow (producer-consumer)")

    val input = InputProcessor.processIntInput((1..2).toSet())
    when (input) {
        1 -> {
            val caseRunner = CaseRunner()
            caseRunner.start()
        }
        2 -> {
            val runner = ChannelFlowRunner
            runner.start()
        }
    }

}