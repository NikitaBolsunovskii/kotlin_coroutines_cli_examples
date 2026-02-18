package ru.bolsco.common

object InputProcessor {

    fun processIntInput(validInputs: Set<Int>): Int {
        while (true) {
            println("Ваш ввод:")
            try {
                val input = readln().toInt()
                if (input in validInputs) {
                    return input
                } else {
                    println("Не корректный ввод, введите одно из значений: ${validInputs.joinToString(", ")}")
                }
            } catch (e: NumberFormatException) {
                println("Не корректный ввод - нужно число!")
            }
        }
    }

}