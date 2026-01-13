package org.apache.james.jmap.method

import eu.timepit.refined.auto._
import jakarta.inject.Inject
import org.apache.james.jmap.core.CapabilityIdentifier.{CapabilityIdentifier, JMAP_CORE}
import org.apache.james.jmap.core.Invocation.{Arguments, MethodName}
import org.apache.james.jmap.core.{Invocation, SessionTranslator}
import org.apache.james.jmap.json.ResponseSerializer
import org.apache.james.jmap.model.{CalendarEventQueryRequest, CalendarEventQueryResponse}
import org.apache.james.jmap.routes.SessionSupplier
import org.apache.james.mailbox.MailboxSession
import org.apache.james.metrics.api.MetricFactory
import play.api.libs.json.{JsError, JsSuccess, Json}
import reactor.core.scala.publisher.SMono

class CalendarEventQueryMethod @Inject()(
                                          val metricFactory: MetricFactory,
                                          val sessionSupplier: SessionSupplier,
                                          val sessionTranslator: SessionTranslator,
                                          val calendarRepository: CalendarRepository
                                        ) extends MethodRequiringAccountId[CalendarEventQueryRequest] {

  override val methodName: MethodName = MethodName("CalendarEvent/query")
  override val requiredCapabilities: Set[CapabilityIdentifier] = Set(JMAP_CORE)

  override def doProcess(
                          capabilities: Set[CapabilityIdentifier],
                          invocation: InvocationWithContext,
                          mailboxSession: MailboxSession,
                          request: CalendarEventQueryRequest
                        ): SMono[InvocationWithContext] = {

    calendarRepository.queryEvents(request.accountId, request.filter.map(_.toString()))
      .map { eventIds =>
        CalendarEventQueryResponse(
          accountId = request.accountId,
          queryState = "query-state-001",
          canCalculateChanges = false,
          position = 0,
          ids = eventIds
        )
      }
      .map(response => {
        val responseJson = Json.toJsObject(response)
        Invocation(
          methodName = methodName,
          arguments = Arguments(responseJson),
          methodCallId = invocation.invocation.methodCallId
        )
      })
      .map(InvocationWithContext(_, invocation.processingContext))
  }

  override def getRequest(
                           mailboxSession: MailboxSession,
                           invocation: Invocation
                         ): Either[IllegalArgumentException, CalendarEventQueryRequest] = {
    CalendarEventQueryRequest.reads.reads(invocation.arguments.value) match {
      case JsSuccess(request, _) => Right(request)
      case JsError(errors) => Left(new IllegalArgumentException(s"Invalid CalendarEvent/query request: $errors"))
    }
  }
}