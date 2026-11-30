package no.nav.helsemelding.outbound.processing.conversion

import arrow.core.Either
import arrow.core.raise.either
import arrow.core.raise.ensure
import arrow.core.raise.withError
import no.nav.helsemelding.messageconverter.AdditionalMessageInfoProvider
import no.nav.helsemelding.messageconverter.MessageConverter
import no.nav.helsemelding.messageconverter.MsgHeadMessageConverter
import no.nav.helsemelding.messageconverter.error.AdditionalMessageInfoError
import no.nav.helsemelding.messageconverter.json.OutgoingDialogMessageSerializer
import no.nav.helsemelding.messageconverter.msghead.model.AdditionalMessageInfo
import no.nav.helsemelding.outbound.processing.config.Edi
import no.nav.helsemelding.outbound.processing.model.EdiVersion
import no.nav.helsemelding.outbound.processing.model.EdiVersion.EDI_1_0
import no.nav.helsemelding.outbound.processing.model.EdiVersion.EDI_2_0

interface OutgoingMessageConverter {
    suspend fun outgoingDialogMessageJsonToXml(json: String): Either<OutgoingMessageError, ConvertedMessage>
}

data class ConvertedMessage(
    val xml: String,
    val ediVersion: EdiVersion,
    val officeSystem: String? = null
)

class MsgHeadOutgoingMessageConverter(
    private val additionalMessageInfoResolver: AdditionalMessageInfoResolver,
    private val edi: Edi,
    private val outgoingDialogMessageSerializer: OutgoingDialogMessageSerializer = OutgoingDialogMessageSerializer(),
    private val converterFactory: (AdditionalMessageInfoProvider) -> MessageConverter = { provider ->
        MsgHeadMessageConverter(additionalMessageInfoProvider = provider)
    }
) : OutgoingMessageConverter {
    private val edi10OfficeSystems = edi.providerOfficeSystems.map { it.trim().lowercase() }

    override suspend fun outgoingDialogMessageJsonToXml(json: String): Either<OutgoingMessageError, ConvertedMessage> =
        either {
            val dialogMessage = withError(OutgoingMessageError::Conversion) {
                outgoingDialogMessageSerializer.deserialize(json).bind()
            }
            val (provider, employee) = additionalMessageInfoResolver.resolve(dialogMessage).bind()

            ensure(provider.herId != null || provider.office.herId != null) {
                OutgoingMessageError.Conversion(AdditionalMessageInfoError("Missing her id for message recipient"))
            }
            val officeSystem = provider.office.system?.takeIf { it.isNotBlank() }
            val ediVersion = if (officeSystem?.trim()?.lowercase() in edi10OfficeSystems) EDI_1_0 else EDI_2_0
            val additionalMessageInfo = AdditionalMessageInfo(
                provider = provider,
                employee = employee,
                senderHerId = when (ediVersion) {
                    EDI_1_0 -> edi.edi10SenderHerId
                    EDI_2_0 -> edi.edi20SenderHerId
                }
            )

            val xml = withError(OutgoingMessageError::Conversion) {
                converterFactory(ResolvedAdditionalMessageInfoProvider(additionalMessageInfo))
                    .outgoingDialogMessageJsonToXml(json)
                    .bind()
            }
            ConvertedMessage(xml, ediVersion, officeSystem)
        }
}

class FakeOutgoingMessageConverter(
    private val result: Either<OutgoingMessageError, ConvertedMessage> =
        Either.Right(ConvertedMessage("<xml />", EDI_2_0))
) : OutgoingMessageConverter {
    val payloads = mutableListOf<String>()

    override suspend fun outgoingDialogMessageJsonToXml(json: String): Either<OutgoingMessageError, ConvertedMessage> {
        payloads.add(json)
        return result
    }
}
