package ru.bolsco.runner

import ru.bolsco.common.InputProcessor
import ru.bolsco.runner.CaseLogicProvider.provide

class CaseRunner {
    fun start() {
        for (case in CaseLogicProvider.Case.entries) {
            println("${case.ordinal}. $case")
        }
        val validInputs = CaseLogicProvider.Case.entries.map { it.ordinal }.toSet()
        val input = InputProcessor.processIntInput(validInputs)
        runCase(CaseLogicProvider.Case.entries[input])
    }

    private fun runCase(case: CaseLogicProvider.Case) {
        case.provide().invoke()
    }

}