package org.apache.james.jmap.method

import eu.timepit.refined.auto._
import jakarta.inject.Inject
import org.apache.james.jmap.core.CapabilityIdentifier.{CapabilityIdentifier, JMAP_CORE}
import org.apache.james.jmap.core.Invocation.{Arguments, MethodName}
import org.apache.james.jmap.core.{ErrorCode, Invocation, SessionTranslator}
import org.apache.james.jmap.model._
import org.apache.james.jmap.routes.SessionSupplier
import org.apache.james.mailbox.MailboxSession
import org.apache.james.metrics.api.MetricFactory
import play.api.libs.json.{JsError, JsSuccess, Json}
import reactor.core.scala.publisher.SMono

class ContactCardQueryMethod @Inject()(
                                        val metricFactory: MetricFactory,
                                        val sessionSupplier: SessionSupplier,
                                        val sessionTranslator: SessionTranslator,
                                        val contactRepository: ContactCardRepository
                                      ) extends MethodRequiringAccountId[ContactCardQueryRequest] {

  override val methodName: MethodName = MethodName("ContactCard/query")

  override val requiredCapabilities: Set[CapabilityIdentifier] = Set(JMAP_CORE)

  override def doProcess(
                          capabilities: Set[CapabilityIdentifier],
                          invocation: InvocationWithContext,
                          mailboxSession: MailboxSession,
                          request: ContactCardQueryRequest
                        ): SMono[InvocationWithContext] = {

    // Import ALL the implicit formats at the beginning of the method
    import ContactCard._
    import ContactCardQueryResponse._

    contactRepository.queryContacts(request.accountId, None)
      .map(contactIds => {
        // Apply limit if specified
        val limitedIds = request.limit match {
          case Some(limit) => contactIds.take(limit)
          case None => contactIds
        }

        val response = ContactCardQueryResponse(
          accountId = request.accountId,
          queryState = "query-state-001",
          canCalculateChanges = false,
          position = request.position.getOrElse(0),
          ids = limitedIds,
          total = Some(contactIds.length),
          limit = request.limit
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
            description = s"Failed to query contacts: ${e.getMessage}",
            methodCallId = invocation.invocation.methodCallId
          ),
          processingContext = invocation.processingContext
        ))
      })
  }

  override def getRequest(mailboxSession: MailboxSession, invocation: Invocation): Either[Exception, ContactCardQueryRequest] = {
    import ContactCardQueryRequest.format

    Json.fromJson[ContactCardQueryRequest](invocation.arguments.value) match {
      case JsSuccess(request, _) => Right(request)
      case JsError(errors) => Left(new IllegalArgumentException(s"Invalid ContactCard/query request: $errors"))
    }
  }
}