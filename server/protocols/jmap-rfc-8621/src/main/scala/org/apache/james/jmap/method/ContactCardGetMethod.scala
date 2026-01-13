package org.apache.james.jmap.method

import eu.timepit.refined.auto._
import jakarta.inject.Inject
import org.apache.james.jmap.core.CapabilityIdentifier.{CapabilityIdentifier, JMAP_CORE, JMAP_CONTACTS}
import org.apache.james.jmap.core.Invocation.{Arguments, MethodName}
import org.apache.james.jmap.core.{ErrorCode, Invocation, SessionTranslator}
import org.apache.james.jmap.json.ResponseSerializer
import org.apache.james.jmap.model._
import org.apache.james.jmap.routes.SessionSupplier
import org.apache.james.mailbox.MailboxSession
import org.apache.james.metrics.api.MetricFactory
import play.api.libs.json.{JsError, JsObject, JsSuccess, Json}
import reactor.core.scala.publisher.SMono

class ContactCardGetMethod @Inject()(
                                      val metricFactory: MetricFactory,
                                      val sessionSupplier: SessionSupplier,
                                      val sessionTranslator: SessionTranslator,
                                      val contactRepository: ContactCardRepository
                                    ) extends MethodRequiringAccountId[ContactCardGetRequest] {

  override val methodName: MethodName = MethodName("ContactCard/get")

//  override val requiredCapabilities: Set[CapabilityIdentifier] = Set(JMAP_CORE)

  override val requiredCapabilities: Set[CapabilityIdentifier] = Set(JMAP_CORE, JMAP_CONTACTS)

//  override val requiredCapabilities: Set[CapabilityIdentifier] = Set(JMAP_CORE, CapabilityIdentifier.JMAP_CONTACTS)


  override def doProcess(
                          capabilities: Set[CapabilityIdentifier],
                          invocation: InvocationWithContext,
                          mailboxSession: MailboxSession,
                          request: ContactCardGetRequest
                        ): SMono[InvocationWithContext] = {

    // Import ALL the implicit formats at the beginning of the method
    import ContactCard._
    import ContactCardGetResponse._

    contactRepository.getContacts(request.accountId, request.ids)
      .map(contacts => {
        val response = ContactCardGetResponse(
          accountId = request.accountId,
          state = "static-state-001",
          list = contacts,
          notFound = request.ids.getOrElse(List.empty).filterNot(id =>
            contacts.exists(_.id == id)
          )
        )

        InvocationWithContext(
          invocation = Invocation(
            methodName = methodName,
            arguments = Arguments(Json.toJsObject(response)),
            methodCallId = invocation.invocation.methodCallId
          ),
          processingContext = invocation.processingContext
        )
      })
      .onErrorResume(e => {
        SMono.just(InvocationWithContext(
          invocation = Invocation.error(
            errorCode = ErrorCode.ServerFail,
            description = s"Failed to get contacts: ${e.getMessage}",
            methodCallId = invocation.invocation.methodCallId
          ),
          processingContext = invocation.processingContext
        ))
      })
  }

  override def getRequest(mailboxSession: MailboxSession, invocation: Invocation): Either[Exception, ContactCardGetRequest] = {
    import ContactCardGetRequest.format

    Json.fromJson[ContactCardGetRequest](invocation.arguments.value) match {
      case JsSuccess(request, _) => Right(request)
      case JsError(errors) => Left(new IllegalArgumentException(s"Invalid ContactCard/get request: $errors"))
    }
  }
}