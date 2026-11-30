package no.nav.helsemelding.outbound.processing.conversion

import arrow.core.Either
import io.kotest.assertions.arrow.core.shouldBeLeft
import io.kotest.assertions.arrow.core.shouldBeRight
import io.kotest.core.spec.style.StringSpec
import io.kotest.matchers.shouldBe
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import no.nav.helsemelding.messageconverter.AdditionalMessageInfoProvider
import no.nav.helsemelding.messageconverter.MessageConverter
import no.nav.helsemelding.messageconverter.MsgHeadMessageConverter
import no.nav.helsemelding.messageconverter.json.OutgoingDialogMessageSerializer
import no.nav.helsemelding.messageconverter.msghead.model.Employee
import no.nav.helsemelding.outbound.processing.client.pdl.model.GraphQlError
import no.nav.helsemelding.outbound.processing.client.providerregistry.createProvider
import no.nav.helsemelding.outbound.processing.config.Edi
import no.nav.helsemelding.outbound.processing.model.EdiVersion
import kotlin.uuid.Uuid

private val ediConfig = Edi(edi10SenderHerId = 801, edi20SenderHerId = 802)

class OutgoingMessageConverterSpec : StringSpec(
    {
        val messageInfo = resolvedMessageInfo()

        "should resolve additional info before converting with synchronous provider" {
            val dialogMessage = outgoingDialogMessage()
            val json = OutgoingDialogMessageSerializer().serialize(dialogMessage).shouldBeRight()
            val resolver = FakeAdditionalMessageInfoResolver().apply {
                givenAdditionalMessageInfo(dialogMessage.id, Either.Right(messageInfo))
            }
            val messageConverter = mockk<MessageConverter>()
            lateinit var provider: AdditionalMessageInfoProvider
            every { messageConverter.outgoingDialogMessageJsonToXml(json) } answers {
                val info = provider.getAdditionalMessageInfo(dialogMessage).shouldBeRight()
                info.provider shouldBe messageInfo.provider
                info.employee shouldBe messageInfo.employee
                info.senderHerId shouldBe 802
                Either.Right("<xml />")
            }

            val converter = MsgHeadOutgoingMessageConverter(
                additionalMessageInfoResolver = resolver,
                edi = ediConfig,
                converterFactory = {
                    provider = it
                    messageConverter
                }
            )

            converter.outgoingDialogMessageJsonToXml(json).shouldBeRight() shouldBe
                ConvertedMessage("<xml />", EdiVersion.EDI_2_0, officeSystem = "Webmed")

            verify(exactly = 1) {
                messageConverter.outgoingDialogMessageJsonToXml(json)
            }
        }

        "should write the EDI 1.0 sender when the office system matches the list regardless of case or surrounding whitespace" {
            val converted = convert(messageInfo, ediOfficeSystems = listOf("  webmed ")).shouldBeRight()
            val metadata = MsgHeadMessageConverter().extractMetadata(converted.xml).shouldBeRight()

            converted.ediVersion shouldBe EdiVersion.EDI_1_0
            converted.officeSystem shouldBe "Webmed"
            metadata.senderHerId shouldBe 801
            metadata.receiverHerIds shouldBe listOf(701)
        }

        "should write the EDI 2.0 sender when the office system is outside the list" {
            val converted = convert(messageInfo, ediOfficeSystems = listOf("Another system")).shouldBeRight()
            val metadata = MsgHeadMessageConverter().extractMetadata(converted.xml).shouldBeRight()

            converted.ediVersion shouldBe EdiVersion.EDI_2_0
            converted.officeSystem shouldBe "Webmed"
            metadata.senderHerId shouldBe 802
            metadata.receiverHerIds shouldBe listOf(701)
        }

        "should use the office HER ID when the practitioner has none" {
            val info = messageInfo.copy(provider = messageInfo.provider.copy(herId = null))
            val converted = convert(info, ediOfficeSystems = listOf("Webmed")).shouldBeRight()
            val metadata = MsgHeadMessageConverter().extractMetadata(converted.xml).shouldBeRight()

            converted.ediVersion shouldBe EdiVersion.EDI_1_0
            metadata.senderHerId shouldBe 801
            metadata.receiverHerIds shouldBe listOf(702)
        }

        "should use EDI 2.0 and omit the office system when it is missing or blank" {
            val provider = messageInfo.provider

            for (system in listOf(null, "  ")) {
                val info = messageInfo.copy(provider = provider.copy(office = provider.office.copy(system = system)))
                val converted = convert(info, ediOfficeSystems = listOf("Webmed", "")).shouldBeRight()

                converted.ediVersion shouldBe EdiVersion.EDI_2_0
                converted.officeSystem shouldBe null
            }
        }

        "should return a conversion error when the recipient has no HER ID" {
            val provider = messageInfo.provider
            val info = messageInfo.copy(provider = provider.copy(herId = null, office = provider.office.copy(herId = null)))

            val error = convert(info, ediOfficeSystems = listOf("Webmed")).shouldBeLeft()

            error.message shouldBe "Missing her id for message recipient"
        }

        "should return resolver error without converting" {
            val dialogMessage = outgoingDialogMessage()
            val json = OutgoingDialogMessageSerializer().serialize(dialogMessage).shouldBeRight()
            val resolver = FakeAdditionalMessageInfoResolver()
            val messageConverter = mockk<MessageConverter>()
            val outgoingMessageError = OutgoingMessageError.Client(
                GraphQlError("Missing additional message info for message ${dialogMessage.id}")
            )
            resolver.givenAdditionalMessageInfo(dialogMessage.id, Either.Left(outgoingMessageError))

            val converter = MsgHeadOutgoingMessageConverter(
                additionalMessageInfoResolver = resolver,
                edi = ediConfig,
                converterFactory = { messageConverter }
            )

            val error = converter.outgoingDialogMessageJsonToXml(json).shouldBeLeft()

            error shouldBe outgoingMessageError
            verify(exactly = 0) {
                messageConverter.outgoingDialogMessageJsonToXml(any())
            }
        }
    }
)

private suspend fun convert(
    messageInfo: ResolvedMessageInfo,
    ediOfficeSystems: List<String>
): Either<OutgoingMessageError, ConvertedMessage> {
    val dialogMessage = outgoingDialogMessage(providerId = messageInfo.provider.providerReference)
    val json = OutgoingDialogMessageSerializer().serialize(dialogMessage).shouldBeRight()
    val resolver = FakeAdditionalMessageInfoResolver().apply {
        givenAdditionalMessageInfo(dialogMessage.id, Either.Right(messageInfo))
    }

    return MsgHeadOutgoingMessageConverter(resolver, ediConfig.copy(providerOfficeSystems = ediOfficeSystems))
        .outgoingDialogMessageJsonToXml(json)
}

private fun resolvedMessageInfo(): ResolvedMessageInfo {
    val personident = personident("24274116206")
    val provider = createProvider(Uuid.random())

    return ResolvedMessageInfo(
        provider = provider.copy(herId = 701, office = provider.office.copy(herId = 702, system = "Webmed")),
        employee = Employee(
            personident = personident,
            firstName = "Ola",
            middleName = "Jens",
            lastName = "Nordmann"
        )
    )
}
