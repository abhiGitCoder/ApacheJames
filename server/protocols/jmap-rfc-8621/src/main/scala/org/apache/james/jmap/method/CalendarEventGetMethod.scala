package org.apache.james.jmap.method

import eu.timepit.refined.auto._
import jakarta.inject.Inject
import org.apache.james.jmap.core.CapabilityIdentifier.{CapabilityIdentifier, JMAP_CORE}
import org.apache.james.jmap.core.Invocation.{Arguments, MethodName}
import org.apache.james.jmap.core.{Invocation, SessionTranslator}
import org.apache.james.jmap.json.ResponseSerializer
import org.apache.james.jmap.model.{CalendarEventGetRequest, CalendarEventGetResponse}
import org.apache.james.jmap.routes.SessionSupplier
import org.apache.james.mailbox.MailboxSession
import org.apache.james.metrics.api.MetricFactory
import play.api.libs.json.{JsError, JsSuccess, Json}
import reactor.core.scala.publisher.SMono

class CalendarEventGetMethod @Inject()(
                                        val metricFactory: MetricFactory,
                                        val sessionSupplier: SessionSupplier,
                                        val sessionTranslator: SessionTranslator,
                                        val calendarRepository: CalendarRepository
                                      ) extends MethodRequiringAccountId[CalendarEventGetRequest] {

  override val methodName: MethodName = MethodName("CalendarEvent/get")
  override val requiredCapabilities: Set[CapabilityIdentifier] = Set(JMAP_CORE)

  override def doProcess(
                          capabilities: Set[CapabilityIdentifier],
                          invocation: InvocationWithContext,
                          mailboxSession: MailboxSession,
                          request: CalendarEventGetRequest
                        ): SMono[InvocationWithContext] = {

    calendarRepository.getEvents(request.accountId, request.ids)
      .map { events =>
        val notFound = request.ids match {
          case Some(requestedIds) =>
            val foundIds = events.map(_.id).toSet
            requestedIds.filterNot(foundIds.contains)
          case None =>
            List.empty
        }

        CalendarEventGetResponse(
          accountId = request.accountId,
          state = "event-state-001",
          list = events,
          notFound = notFound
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
                         ): Either[IllegalArgumentException, CalendarEventGetRequest] = {
    CalendarEventGetRequest.reads.reads(invocation.arguments.value) match {
      case JsSuccess(request, _) => Right(request)
      case JsError(errors) => Left(new IllegalArgumentException(s"Invalid CalendarEvent/get request: $errors"))
    }
  }
}