//! Protobuf transport for canonical Repo, Session, and Agent resources.
//!
//! This adapter owns authentication, strict wire decoding, and canonical wire
//! projection only. Authorization, idempotency, defaults, persistence, and
//! transcript state transitions remain in [`RepoApplication`] and [`SessionApplication`].

use athena_core_control::grpc_caller_policy::GrpcSurface;
use athena_proto::session::v1 as pb;
use tonic::{Request, Response, Status};
#[cfg(test)]
use tower::Layer;

use crate::run_api::{
    grpc_support::{application_status, authenticate_caller_for_surface, parse_uuid},
    proto_timestamp, RunCaller,
};

use super::{RepoApplication, SessionApplication};

pub(super) mod projection;
mod wire;

#[cfg(test)]
mod tests;

#[derive(Clone)]
pub(crate) struct SessionGrpcAdapter {
    stream: crate::session_stream::AgentStream,
    application: SessionApplication,
    auth: crate::auth::AuthConfig,
    execution_claim_lease_ttl_seconds: i32,
}

#[derive(Clone)]
pub(crate) struct RepoGrpcAdapter {
    application: RepoApplication,
    auth: crate::auth::AuthConfig,
    execution_claim_lease_ttl_seconds: i32,
}

pub(crate) struct SessionGrpcServices {
    pub inference: pb::inference_service_server::InferenceServiceServer<SessionGrpcAdapter>,
    pub repo: pb::repo_service_server::RepoServiceServer<RepoGrpcAdapter>,
    pub session: pb::session_service_server::SessionServiceServer<SessionGrpcAdapter>,
    pub agent: pb::agent_service_server::AgentServiceServer<SessionGrpcAdapter>,
}

#[cfg(test)]
impl SessionGrpcServices {
    /// Compose native gRPC and gRPC-Web without adding a second CORS owner.
    pub(crate) fn into_axum_router(self) -> axum::Router {
        let grpc_web = tonic_web::GrpcWebLayer::new();
        tonic::service::Routes::new(grpc_web.layer(self.repo))
            .add_service(grpc_web.layer(self.inference))
            .add_service(grpc_web.layer(self.session))
            .add_service(grpc_web.layer(self.agent))
            .into_axum_router()
    }
}

pub(crate) fn grpc_services(
    application: SessionApplication,
    auth: crate::auth::AuthConfig,
    execution_claim_lease_ttl_seconds: i32,
) -> SessionGrpcServices {
    let repo_adapter = RepoGrpcAdapter {
        application: RepoApplication::new(
            application.store.clone(),
            application.runtime.clone(),
            application.response_waiters.clone(),
        ),
        auth: auth.clone(),
        execution_claim_lease_ttl_seconds,
    };
    let adapter = SessionGrpcAdapter {
        stream: crate::session_stream::AgentStream::new(
            application.store.clone(),
            application.runtime.clone(),
            auth.clone(),
            application.interactive_connection_capacity,
            application.gateway.session_fanout(),
        ),
        application,
        auth,
        execution_claim_lease_ttl_seconds,
    };
    SessionGrpcServices {
        inference: pb::inference_service_server::InferenceServiceServer::new(adapter.clone()),
        repo: pb::repo_service_server::RepoServiceServer::new(repo_adapter),
        session: pb::session_service_server::SessionServiceServer::new(adapter.clone()),
        agent: pb::agent_service_server::AgentServiceServer::new(adapter),
    }
}

impl SessionGrpcAdapter {
    fn model_catalog(&self) -> crate::models_catalog::ModelCatalogApplication {
        crate::models_catalog::ModelCatalogApplication::new(
            self.application.store.clone(),
            self.application.inference.clone(),
            self.application.credential_cipher.clone(),
        )
    }

    async fn authenticate<T>(&self, request: &Request<T>) -> Result<RunCaller, Status> {
        self.authenticate_surface(request, GrpcSurface::SessionService)
            .await
    }

    async fn authenticate_surface<T>(
        &self,
        request: &Request<T>,
        surface: GrpcSurface,
    ) -> Result<RunCaller, Status> {
        authenticate_caller_for_surface(
            self.application.store.pool(),
            &self.auth,
            request,
            self.execution_claim_lease_ttl_seconds,
            surface,
        )
        .await
    }

    async fn authenticate_agent_read<T>(&self, request: &Request<T>) -> Result<RunCaller, Status> {
        let caller = self
            .authenticate_surface(request, GrpcSurface::AgentService)
            .await?;
        // Controller observation can use ViewRuns at the target. Delegated clients
        // must still have ViewSessions on the Agent service itself.
        use athena_core_control::LabAction::ViewSessions;
        let store = &self.application.store;
        match &caller {
            RunCaller::ApiCredential(cred) => {
                crate::auth::enforce_credential_lab_action(store, cred, None, ViewSessions)
                    .await
                    .map_err(application_status)?
            }
            RunCaller::McpRepl(scope) => {
                store
                    .authorize_lab_action(scope.lab_id, scope.user_id, ViewSessions)
                    .await
                    .map_err(|e| {
                        application_status(crate::ApplicationError::known_from_store_error(e))
                    })?;
            }
            _ => {}
        }
        Ok(caller)
    }
}

impl RepoGrpcAdapter {
    async fn authenticate<T>(&self, request: &Request<T>) -> Result<RunCaller, Status> {
        authenticate_caller_for_surface(
            self.application.store.pool(),
            &self.auth,
            request,
            self.execution_claim_lease_ttl_seconds,
            GrpcSurface::RepoService,
        )
        .await
    }
}

#[tonic::async_trait]
impl pb::repo_service_server::RepoService for RepoGrpcAdapter {
    async fn list_repo_branches(
        &self,
        request: Request<pb::ListRepoBranchesRequest>,
    ) -> Result<Response<pb::RepoBranches>, Status> {
        let caller = self.authenticate(&request).await?;
        let request = request.into_inner();
        let source = match pb::RepoBranchSource::try_from(request.source) {
            Ok(pb::RepoBranchSource::Published) => super::RepoBranchSource::Published,
            Ok(pb::RepoBranchSource::Origin) => super::RepoBranchSource::Origin,
            _ => {
                return Err(application_status(crate::ApplicationError::known_invalid(
                    "invalid_enum",
                    "source",
                    "Select published or origin",
                )))
            }
        };
        let command = wire::get_repo(pb::GetRepoRequest {
            lab_id: request.lab_id,
            canonical_ref: request.canonical_ref,
        })
        .map_err(application_status)?;
        let result = self
            .application
            .list_repo_branches(&caller, command, source)
            .await
            .map_err(application_status)?;
        Ok(Response::new(pb::RepoBranches {
            source: request.source,
            branches: result
                .branches
                .into_iter()
                .map(|branch| pb::RepoBranch {
                    name: branch.name,
                    commit_sha: branch.commit_sha,
                })
                .collect(),
        }))
    }

    async fn create_repo_branch(
        &self,
        request: Request<pb::CreateRepoBranchRequest>,
    ) -> Result<Response<pb::RequestedRepoSelection>, Status> {
        let caller = self.authenticate(&request).await?;
        let command = wire::create_repo_branch(request.into_inner()).map_err(application_status)?;
        let selection = self
            .application
            .create_repo_branch(&caller, command)
            .await
            .map_err(application_status)?;
        Ok(Response::new(pb::RequestedRepoSelection {
            canonical_ref: selection.canonical_ref,
            branch_name: selection.branch_name,
        }))
    }

    async fn retire_repo_branch(
        &self,
        request: Request<pb::RetireRepoBranchRequest>,
    ) -> Result<Response<pb::RepoBranchRetirement>, Status> {
        let caller = self.authenticate(&request).await?;
        let command = wire::retire_repo_branch(request.into_inner()).map_err(application_status)?;
        let receipt = self
            .application
            .retire_repo_branch(&caller, command)
            .await
            .map_err(application_status)?;
        // Share MCP's canonical cleanup projection, requesting only the summary.
        let (status, _) = self
            .application
            .repo_retirement_status(&receipt, 0, 0)
            .await
            .map_err(application_status)?;
        Ok(Response::new(projection::repo_retirement(status)))
    }

    async fn list_repos(
        &self,
        request: Request<pb::ListReposRequest>,
    ) -> Result<Response<pb::ListReposResponse>, Status> {
        let caller = self.authenticate(&request).await?;
        let lab_id = request
            .into_inner()
            .lab_id
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(|value| parse_uuid(value, "lab_id"))
            .transpose()
            .map_err(application_status)?;
        let repos = self
            .application
            .list_repos(&caller, lab_id)
            .await
            .map_err(application_status)?;
        Ok(Response::new(pb::ListReposResponse {
            repos: repos.into_iter().map(projection::repo).collect(),
        }))
    }

    async fn get_repo(
        &self,
        request: Request<pb::GetRepoRequest>,
    ) -> Result<Response<pb::Repo>, Status> {
        let caller = self.authenticate(&request).await?;
        let command = wire::get_repo(request.into_inner()).map_err(application_status)?;
        let resource = self
            .application
            .get_repo(&caller, command)
            .await
            .map_err(application_status)?;
        Ok(Response::new(projection::repo(resource)))
    }
}

#[tonic::async_trait]
impl pb::session_service_server::SessionService for SessionGrpcAdapter {
    async fn list_sessions(
        &self,
        request: Request<pb::ListSessionsRequest>,
    ) -> Result<Response<pb::ListSessionsResponse>, Status> {
        let caller = self.authenticate(&request).await?;
        let inner = request.into_inner();
        let lab_id = inner
            .lab_id
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(|value| parse_uuid(value, "lab_id"))
            .transpose()
            .map_err(application_status)?;
        let (resolved_lab_id, rows) = self
            .application
            .list_sessions_for_caller(
                &caller,
                lab_id,
                inner.include_archived,
                inner.include_unlisted,
            )
            .await
            .map_err(application_status)?;
        let lab_id_str = resolved_lab_id.to_string();
        let sessions = rows
            .into_iter()
            .map(|row| pb::SessionListItem {
                session_id: row.id.to_string(),
                lab_id: lab_id_str.clone(),
                title: row
                    .title
                    .unwrap_or_else(|| athena_core_control::default_session_title(row.id)),
                archived: row.archived_at.is_some(),
                unlisted: !row.visible,
                run_count: u32::try_from(row.run_count).unwrap_or(u32::MAX),
                created_at: Some(proto_timestamp(row.created_at)),
                updated_at: Some(proto_timestamp(row.last_activity)),
            })
            .collect();
        Ok(Response::new(pb::ListSessionsResponse { sessions }))
    }

    async fn archive_session(
        &self,
        request: Request<pb::ArchiveSessionRequest>,
    ) -> Result<Response<pb::ArchiveSessionResponse>, Status> {
        let caller = self.authenticate(&request).await?;
        let request = request.into_inner();
        let session_id =
            parse_uuid(&request.session_id, "session_id").map_err(application_status)?;
        let operation_id =
            parse_uuid(&request.operation_id, "operation_id").map_err(application_status)?;
        let lab_id = request
            .lab_id
            .as_deref()
            .map(|id| parse_uuid(id, "lab_id"))
            .transpose()
            .map_err(application_status)?;
        self.application
            .archive_session(&caller, lab_id, session_id, operation_id)
            .await
            .map_err(application_status)?;
        Ok(Response::new(pb::ArchiveSessionResponse {
            session_id: session_id.to_string(),
        }))
    }

    async fn remove_session_repo(
        &self,
        request: Request<pb::RemoveSessionRepoRequest>,
    ) -> Result<Response<pb::RemoveSessionRepoResponse>, Status> {
        let caller = self.authenticate(&request).await?;
        let request = request.into_inner();
        let session_id =
            parse_uuid(&request.session_id, "session_id").map_err(application_status)?;
        let attachment_id =
            parse_uuid(&request.attachment_id, "attachment_id").map_err(application_status)?;
        let operation_id =
            parse_uuid(&request.operation_id, "operation_id").map_err(application_status)?;
        self.application
            .remove_repo(&caller, session_id, attachment_id, operation_id)
            .await
            .map_err(application_status)?;
        Ok(Response::new(pb::RemoveSessionRepoResponse {
            attachment_id: attachment_id.to_string(),
        }))
    }

    async fn prepare_session(
        &self,
        request: Request<pb::PrepareSessionRequest>,
    ) -> Result<Response<pb::Session>, Status> {
        let caller = self.authenticate(&request).await?;
        let session_id =
            parse_uuid(&request.get_ref().session_id, "session_id").map_err(application_status)?;
        let resource = self
            .application
            .prepare_session(
                &caller,
                super::PrepareSessionCommand {
                    session_id,
                    target: super::SessionPreparationTarget::All,
                },
            )
            .await
            .map_err(application_status)?;
        Ok(Response::new(projection::session(resource)))
    }

    async fn prepare_session_repo(
        &self,
        request: Request<pb::PrepareSessionRepoRequest>,
    ) -> Result<Response<pb::SessionRepo>, Status> {
        let caller = self.authenticate(&request).await?;
        let command =
            wire::prepare_session_repo(request.into_inner()).map_err(application_status)?;
        let super::SessionPreparationTarget::Repo { attachment_id, .. } = command.target else {
            unreachable!()
        };
        let resource = self
            .application
            .prepare_session(&caller, command)
            .await
            .map_err(application_status)?;
        let repo = resource
            .repos
            .into_iter()
            .find(|repo| repo.id == attachment_id)
            .ok_or_else(|| {
                application_status(crate::ApplicationError::known_not_found(
                    "SessionRepo",
                    attachment_id,
                ))
            })?;
        Ok(Response::new(projection::session_repo(repo)))
    }

    async fn reconcile_session_repo(
        &self,
        request: Request<pb::ReconcileSessionRepoRequest>,
    ) -> Result<Response<pb::SessionRepo>, Status> {
        let caller = self.authenticate(&request).await?;
        let command =
            wire::reconcile_session_repo(request.into_inner()).map_err(application_status)?;
        let (resource, _) = self
            .application
            .reconcile_session_repo(&caller, command)
            .await
            .map_err(application_status)?;
        Ok(Response::new(projection::session_repo(resource)))
    }

    async fn publish_session_repo(
        &self,
        request: Request<pb::PublishSessionRepoRequest>,
    ) -> Result<Response<pb::SessionRepo>, Status> {
        let caller = self.authenticate(&request).await?;
        let command =
            wire::publish_session_repo(request.into_inner()).map_err(application_status)?;
        let (resource, _) = self
            .application
            .publish_session_repo(&caller, command)
            .await
            .map_err(application_status)?;
        Ok(Response::new(projection::session_repo(resource)))
    }

    async fn create_session(
        &self,
        request: Request<pb::CreateSessionRequest>,
    ) -> Result<Response<pb::Session>, Status> {
        let caller = self.authenticate(&request).await?;
        let command = wire::create_session(request.into_inner()).map_err(application_status)?;
        let resource = self
            .application
            .create_session(&caller, command)
            .await
            .map_err(application_status)?;
        Ok(Response::new(projection::session(resource)))
    }

    async fn get_session(
        &self,
        request: Request<pb::GetSessionRequest>,
    ) -> Result<Response<pb::Session>, Status> {
        let caller = self.authenticate(&request).await?;
        let session_id =
            parse_uuid(&request.get_ref().session_id, "session_id").map_err(application_status)?;
        let resource = self
            .application
            .get_session(&caller, session_id)
            .await
            .map_err(application_status)?;
        Ok(Response::new(projection::session(resource)))
    }

    async fn get_origin_session(
        &self,
        request: Request<pb::GetOriginSessionRequest>,
    ) -> Result<Response<pb::SessionOrigin>, Status> {
        let caller = self.authenticate(&request).await?;
        let resource = self
            .application
            .get_origin_session(&caller)
            .await
            .map_err(application_status)?;
        Ok(Response::new(projection::origin(resource)))
    }

    async fn add_session_repos(
        &self,
        request: Request<pb::AddSessionReposRequest>,
    ) -> Result<Response<pb::Session>, Status> {
        let caller = self.authenticate(&request).await?;
        let command = wire::add_session_repos(request.into_inner()).map_err(application_status)?;
        let resource = self
            .application
            .add_session_repos(&caller, command)
            .await
            .map_err(application_status)?;
        Ok(Response::new(projection::session(resource)))
    }

    async fn set_session_authoring_pool(
        &self,
        request: Request<pb::SetSessionAuthoringPoolRequest>,
    ) -> Result<Response<pb::Session>, Status> {
        let caller = self.authenticate(&request).await?;
        let command =
            wire::set_session_authoring_pool(request.into_inner()).map_err(application_status)?;
        let resource = self
            .application
            .set_authoring_pool_ref(&caller, command)
            .await
            .map_err(application_status)?;
        Ok(Response::new(projection::session(resource)))
    }
}

#[tonic::async_trait]
impl pb::agent_service_server::AgentService for SessionGrpcAdapter {
    type WatchAgentStream = crate::session_stream::AgentWatch;

    async fn watch_agent(
        &self,
        request: Request<pb::WatchAgentRequest>,
    ) -> Result<Response<Self::WatchAgentStream>, Status> {
        self.stream.watch(request).await
    }

    async fn get_agent_context(
        &self,
        request: Request<pb::GetAgentContextRequest>,
    ) -> Result<Response<pb::AgentContext>, Status> {
        let caller = self.authenticate_agent_read(&request).await?;
        let context = self
            .application
            .agent_context(&caller)
            .await
            .map_err(application_status)?;
        let mut response = pb::AgentContext {
            current: Some(projection::agent(context.current)),
            ..Default::default()
        };
        for relative in context.family {
            let peer = pb::AgentRelative {
                id: relative.id.to_string(),
                session_id: relative.session_id.to_string(),
                parent_agent_id: relative.parent_agent_id.map(|id| id.to_string()),
                status: relative.status,
                activity: relative.activity,
                active_tools: relative.active_tools,
                ordinal: relative
                    .ordinal
                    .try_into()
                    .map_err(|_| Status::internal("Invalid Agent ordinal"))?,
                display_name: relative.display_name,
                starter_preview: relative.starter_preview,
                pending_count: relative
                    .pending_count
                    .try_into()
                    .map_err(|_| Status::internal("Invalid pending count"))?,
            };
            match relative.relationship.as_str() {
                "parent" => response.parent = Some(peer),
                "sibling" => response.siblings.push(peer),
                "child" => response.children.push(peer),
                _ => return Err(Status::internal("Invalid Agent relationship")),
            }
        }
        Ok(Response::new(response))
    }

    async fn create_agent(
        &self,
        request: Request<pb::CreateAgentRequest>,
    ) -> Result<Response<pb::Agent>, Status> {
        let caller = self
            .authenticate_surface(&request, GrpcSurface::AgentService)
            .await?;
        let command = wire::create_agent(request.into_inner()).map_err(application_status)?;
        let resource = self
            .application
            .create_agent(&caller, command)
            .await
            .map_err(application_status)?;
        Ok(Response::new(projection::agent(resource)))
    }

    async fn get_agent(
        &self,
        request: Request<pb::GetAgentRequest>,
    ) -> Result<Response<pb::Agent>, Status> {
        let caller = self.authenticate_agent_read(&request).await?;
        let agent_id =
            parse_uuid(&request.get_ref().agent_id, "agent_id").map_err(application_status)?;
        let resource = self
            .application
            .get_agent(&caller, agent_id)
            .await
            .map_err(application_status)?;
        Ok(Response::new(projection::agent(resource)))
    }

    async fn list_agents(
        &self,
        request: Request<pb::ListAgentsRequest>,
    ) -> Result<Response<pb::ListAgentsResponse>, Status> {
        let caller = self.authenticate_agent_read(&request).await?;
        let command = wire::list_agents(request.into_inner()).map_err(application_status)?;
        let page = self
            .application
            .list_agents(&caller, command)
            .await
            .map_err(application_status)?;
        Ok(Response::new(projection::agent_page(page)))
    }

    async fn set_agent_model(
        &self,
        request: Request<pb::SetAgentModelRequest>,
    ) -> Result<Response<pb::Agent>, Status> {
        let caller = self
            .authenticate_surface(&request, GrpcSurface::AgentService)
            .await?;
        let command = wire::set_agent_model(request.into_inner()).map_err(application_status)?;
        let resource = self
            .application
            .set_agent_model(&caller, command)
            .await
            .map_err(application_status)?;
        Ok(Response::new(projection::agent(resource)))
    }

    async fn set_agent_approval_mode(
        &self,
        request: Request<pb::SetAgentApprovalModeRequest>,
    ) -> Result<Response<pb::Agent>, Status> {
        let caller = self
            .authenticate_surface(&request, GrpcSurface::AgentService)
            .await?;
        let command =
            wire::set_agent_approval_mode(request.into_inner()).map_err(application_status)?;
        let resource = self
            .application
            .set_agent_approval_mode(&caller, command)
            .await
            .map_err(application_status)?;
        Ok(Response::new(projection::agent(resource)))
    }

    async fn set_agent_role(
        &self,
        request: Request<pb::SetAgentRoleRequest>,
    ) -> Result<Response<pb::Agent>, Status> {
        let caller = self
            .authenticate_surface(&request, GrpcSurface::AgentService)
            .await?;
        let command = wire::set_agent_role(request.into_inner()).map_err(application_status)?;
        let resource = self
            .application
            .set_agent_role(&caller, command)
            .await
            .map_err(application_status)?;
        Ok(Response::new(projection::agent(resource)))
    }

    async fn set_agent_memory_namespaces(
        &self,
        request: Request<pb::SetAgentMemoryNamespacesRequest>,
    ) -> Result<Response<pb::Agent>, Status> {
        let caller = self
            .authenticate_surface(&request, GrpcSurface::AgentService)
            .await?;
        let command =
            wire::set_agent_memory_namespaces(request.into_inner()).map_err(application_status)?;
        let resource = self
            .application
            .set_agent_memory_namespaces(&caller, command)
            .await
            .map_err(application_status)?;
        Ok(Response::new(projection::agent(resource)))
    }

    async fn send_message(
        &self,
        request: Request<pb::SendMessageRequest>,
    ) -> Result<Response<pb::AgentMessageReceipt>, Status> {
        let caller = self
            .authenticate_surface(&request, GrpcSurface::AgentService)
            .await?;
        let command = wire::send_message(request.into_inner()).map_err(application_status)?;
        let receipt = self
            .application
            .send_message(&caller, command)
            .await
            .map_err(application_status)?;
        Ok(Response::new(projection::message_receipt(receipt)))
    }

    async fn stop_agent(
        &self,
        request: Request<pb::StopAgentRequest>,
    ) -> Result<Response<pb::AgentStopReceipt>, Status> {
        let caller = self
            .authenticate_surface(&request, GrpcSurface::AgentService)
            .await?;
        let command = wire::stop_agent(request.into_inner()).map_err(application_status)?;
        let receipt = self
            .application
            .interrupt_agent(&caller, command)
            .await
            .map_err(application_status)?;
        Ok(Response::new(projection::stop_receipt(receipt)))
    }

    async fn close_agent(
        &self,
        request: Request<pb::CloseAgentRequest>,
    ) -> Result<Response<pb::AgentLifecycleReceipt>, Status> {
        let caller = self
            .authenticate_surface(&request, GrpcSurface::AgentService)
            .await?;
        let command = wire::close_agent(request.into_inner()).map_err(application_status)?;
        let receipt = self
            .application
            .close_agent(&caller, command)
            .await
            .map_err(application_status)?;
        Ok(Response::new(projection::lifecycle_receipt(receipt)))
    }

    async fn resume_agent(
        &self,
        request: Request<pb::ResumeAgentRequest>,
    ) -> Result<Response<pb::AgentLifecycleReceipt>, Status> {
        let caller = self
            .authenticate_surface(&request, GrpcSurface::AgentService)
            .await?;
        let command = wire::resume_agent(request.into_inner()).map_err(application_status)?;
        let receipt = self
            .application
            .resume_agent(&caller, command)
            .await
            .map_err(application_status)?;
        Ok(Response::new(projection::lifecycle_receipt(receipt)))
    }

    async fn wait_for_turn(
        &self,
        request: Request<pb::WaitForTurnRequest>,
    ) -> Result<Response<pb::AgentTurn>, Status> {
        let caller = self.authenticate_agent_read(&request).await?;
        let receipt_id =
            parse_uuid(&request.get_ref().receipt_id, "receipt_id").map_err(application_status)?;
        let turn = self
            .application
            .wait_for_turn(&caller, receipt_id)
            .await
            .map_err(application_status)?;
        let response = projection::turn(turn).map_err(application_status)?;
        Ok(Response::new(response))
    }

    async fn respond_to_agent_request(
        &self,
        request: Request<pb::RespondToAgentRequestRequest>,
    ) -> Result<Response<pb::AgentRequestResponseReceipt>, Status> {
        let caller = self
            .authenticate_surface(&request, GrpcSurface::AgentService)
            .await?;
        let command =
            wire::respond_to_agent_request(request.into_inner()).map_err(application_status)?;
        let receipt = self
            .application
            .respond_to_agent_request(&caller, command)
            .await
            .map_err(application_status)?;
        Ok(Response::new(projection::response_receipt(receipt)))
    }

    async fn list_agent_items(
        &self,
        request: Request<pb::ListAgentItemsRequest>,
    ) -> Result<Response<pb::ListAgentItemsResponse>, Status> {
        let caller = self.authenticate_agent_read(&request).await?;
        let command = wire::list_agent_items(request.into_inner()).map_err(application_status)?;
        let page = self
            .application
            .list_agent_items(&caller, command)
            .await
            .map_err(application_status)?;
        let response = projection::agent_item_page(page).map_err(application_status)?;
        Ok(Response::new(response))
    }
}

#[tonic::async_trait]
impl pb::inference_service_server::InferenceService for SessionGrpcAdapter {
    async fn register_connection(
        &self,
        request: Request<pb::RegisterConnectionRequest>,
    ) -> Result<Response<pb::RegisteredInferenceConnection>, Status> {
        let caller = self
            .authenticate_surface(&request, GrpcSurface::InferenceService)
            .await?;
        let body = request.into_inner();
        let lab = body
            .lab_id
            .as_deref()
            .map(|id| parse_uuid(id, "lab_id"))
            .transpose()
            .map_err(application_status)?;
        let input = crate::models_catalog::lab::RegisterConnection {
            name: body.name,
            endpoint_url: body.endpoint_url,
            model_key: body.model_key,
            adapter: body.adapter,
            auth_mode: serde_json::from_value(serde_json::Value::String(body.auth_mode)).map_err(
                |_| {
                    application_status(crate::ApplicationError::known_invalid(
                        "invalid_auth_mode",
                        "auth_mode",
                        "unknown inference authentication scheme",
                    ))
                },
            )?,
            credential: body.credential,
            auth_header_name: body.auth_header_name,
            context_window_tokens: body.context_window_tokens,
            auto_compact_input_tokens: body.auto_compact_input_tokens,
            thinking_options: body
                .thinking_options
                .into_iter()
                .map(crate::inference_thinking::from_wire)
                .collect::<Result<_, _>>()
                .map_err(application_status)?,
        };
        let receipt = crate::models_catalog::lab::register(
            &self.model_catalog(),
            super::reads::principal(&caller),
            lab,
            &body.idempotency_key,
            input,
        )
        .await
        .map_err(application_status)?;
        Ok(Response::new(pb::RegisteredInferenceConnection {
            connection_id: receipt.connection_id.to_string(),
            model_route_id: receipt.model_route_id.to_string(),
            thinking_options: receipt
                .thinking_options
                .into_iter()
                .map(crate::inference_thinking::to_wire)
                .collect(),
        }))
    }

    async fn disable_connection(
        &self,
        request: Request<pb::DisableConnectionRequest>,
    ) -> Result<Response<pb::DisableInferenceConnectionResponse>, Status> {
        let caller = self
            .authenticate_surface(&request, GrpcSurface::InferenceService)
            .await?;
        let body = request.into_inner();
        let lab = body
            .lab_id
            .as_deref()
            .map(|id| parse_uuid(id, "lab_id"))
            .transpose()
            .map_err(application_status)?;
        let connection =
            parse_uuid(&body.connection_id, "connection_id").map_err(application_status)?;
        crate::models_catalog::lab::disable(
            &self.model_catalog(),
            super::reads::principal(&caller),
            lab,
            connection,
        )
        .await
        .map_err(application_status)?;
        Ok(Response::new(pb::DisableInferenceConnectionResponse {}))
    }
}
