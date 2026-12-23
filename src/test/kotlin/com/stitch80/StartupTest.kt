package com.stitch80

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

class StartupTest {

    @Test
    fun `a failed startup exits with status 1`() {
        val exits = mutableListOf<Int>()

        runOrExit({ error("Kafka unreachable") }, exits::add)

        assertEquals(listOf(1), exits)
    }
}
