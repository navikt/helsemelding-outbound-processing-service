package no.nav.helsemelding.outbound.processing.model

data class ProcessedMessage(
    val key: String,
    val payload: String,
    val sourceSystem: String,
    val ediVersion: EdiVersion,
    val officeSystem: String? = null
)
