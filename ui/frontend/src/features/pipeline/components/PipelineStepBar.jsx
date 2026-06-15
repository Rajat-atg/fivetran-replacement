import React from "react";
import { useNavigate } from "react-router-dom";
import { useSelector } from "react-redux";
import { selectEditLockedSections } from "../pipelineSlice";
import { PIPELINE_STEPS, ROUTES } from "../../../utils/constants";

const stepRouteMap = {
  source: ROUTES.SOURCE,
  sink:   ROUTES.SINK,
  contract: ROUTES.CONTRACT_DEDUPE,
  review: ROUTES.REVIEW,
  deploy: ROUTES.DEPLOY,
};

const PipelineStepBar = ({ currentStep }) => {
  const navigate = useNavigate();
  const editLockedSections = useSelector(selectEditLockedSections);
  const stepOrder = ["source", "sink", "contract", "review", "deploy"];

  const currentIdx = stepOrder.indexOf(currentStep);

  return (
    <div className="batch-step-bar">
      {PIPELINE_STEPS.map((step, i) => {
        const done   = i < currentIdx;
        const active = i === currentIdx;
        const state  = done ? "done" : active ? "active" : "idle";
        const canNavigate = done && (!editLockedSections || step.key === "contract");

        return (
          <React.Fragment key={step.key}>
            <div
              className={`batch-step-node ${state}`}
              onClick={() => canNavigate && navigate(stepRouteMap[step.key])}
              title={canNavigate ? `Back to ${step.label}` : step.label}
            >
              <div className={`batch-step-circle ${state}`}>
                {done ? (
                  <svg width="14" height="14" viewBox="0 0 14 14" fill="none">
                    <path d="M2.5 7l3 3L11.5 4" stroke="white" strokeWidth="2"
                      strokeLinecap="round" strokeLinejoin="round" />
                  </svg>
                ) : (
                  <span style={{ opacity: active ? 1 : 0.45, fontSize: 15 }}>
                    {step.icon}
                  </span>
                )}
              </div>
              <span className={`batch-step-label ${state}`}>{step.label}</span>
            </div>

            {i < PIPELINE_STEPS.length - 1 && (
              <div
                className="batch-step-connector"
                style={{
                  background: done
                    ? "#34a853"
                    : `linear-gradient(90deg, ${done ? "#34a853" : "rgba(255,255,255,0.1)"}, rgba(255,255,255,0.07))`,
                }}
              />
            )}
          </React.Fragment>
        );
      })}
    </div>
  );
};

export default PipelineStepBar;
