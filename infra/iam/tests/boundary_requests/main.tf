# Decides requests against the permissions boundary each project role carries, the way IAM evaluates one policy: an explicit Deny wins, else an
# Allow whose action, resource and conditions all match, else an implicit deny. It models Action and NotAction, Resource and NotResource, the
# wildcards * and ? and the condition operators StringEquals, StringLike, ArnEquals, ArnLike, Bool and Null.
#
# A role grant is a pattern, not one request, so the evaluator fails closed: it accepts a grant only when it proves that every request the grant
# allows is allowed by one boundary Allow and refused by no boundary Deny.
# - Containment: a granted pattern is inside a boundary pattern when the grant is literal and matches it, when both are the same text, or when
#   the boundary pattern ends in * and the rest of it matches the start of the grant's literal prefix.
# - Overlap: a granted pattern and a boundary Deny pattern are disjoint only when the grant or the Deny is literal and does not match the other,
#   or when their literal prefixes or their literal suffixes conflict. Any other pair counts as overlapping, so the Deny refuses the grant.
# - Resource "*": an action of a service in own_arn_services names only "*" or an ARN of its own service, per the Service Authorization
#   Reference. Any other action on "*" is taken to reach every resource.
# - Conditions: a boundary condition holds only when a role condition of the same statement on the same key implies it, comparing operator
#   and values: StringEquals by StringEquals with a subset of values, a pattern operator by StringEquals values it matches or by patterns of
#   the same family it contains, Null false by any supported operator on the key and Null true by Null true. A role condition with another
#   operator on a key that the boundary tests is listed in unsupported. One on a key that the boundary never tests can only narrow the grant,
#   so it cannot change the decision; it is listed in narrowing_role_conditions instead.
# - ARNs: IAM compares ARNs component by component, so a wildcard in an ARN never crosses the ':' between the first five components. Every
#   comparison that involves an ARN (a resource, or a value of ArnEquals or ArnLike) is made with the whole-text matching above and again
#   component by component. A containment holds only when both hold. A request matches a pattern only when both match. A grant keeps the
#   whole-text overlap with a Deny or an Allow NotResource, which finds every overlap the component matching finds, so the grant stays
#   refused. An ARN that does not split into six components cannot be proven component by component. Only the pattern "*", a granted "*"
#   in an overlap and identical text are exempt. Every comparison that holds as whole text but is not proven by component relies on a
#   wildcard crossing ':' or on an ARN without six components, so it is listed in unsupported whatever the grant's or request's outcome.
# A boundary statement with another operator and a role statement with NotAction or NotResource are listed in unsupported as well.
locals {
  supported_operators = ["StringEquals", "StringLike", "ArnEquals", "ArnLike", "Bool", "Null"]
  pattern_operators   = ["StringLike", "ArnEquals", "ArnLike"]
  own_arn_services    = ["ecs", "autoscaling"]

  boundary_documents = { for arn, text in var.boundaries : arn => jsondecode(text).Statement }
  role_documents     = [for policy in var.role_policies : { role = policy.role, statements = jsondecode(policy.policy).Statement }]

  # Every action (lower case), resource and condition value in any policy, with the ARN prefix of each granted action's service.
  pattern_texts = distinct(concat(["*"],
    flatten([for arn, statements in local.boundary_documents : [for statement in statements : concat(
      [for pattern in flatten([try(statement.Action, statement.NotAction)]) : lower(pattern)],
      flatten([try(statement.Resource, statement.NotResource)]),
      flatten([for operator, entries in try(statement.Condition, {}) : [for key, values in entries : [for value in flatten([values]) : tostring(value)]]]),
    )]]),
    flatten([for document in local.role_documents : [for statement in document.statements : concat(
      [for pattern in flatten([try(statement.Action, [])]) : lower(pattern)],
      flatten([try(statement.Resource, [])]),
      [for pattern in flatten([try(statement.Action, [])]) : "arn:aws:${lower(split(":", pattern)[0])}:*"],
      flatten([for operator, entries in try(statement.Condition, {}) : [for key, values in entries : [for value in flatten([values]) : tostring(value)]]]),
    )]]),
  ))

  # The six components of each ARN text: the first five split at ':' and the rest, which may hold ':', as the sixth. Empty when the text is
  # not an ARN of six components.
  arn_parts = {
    for text in local.pattern_texts : text => (
      startswith(text, "arn:") && length(split(":", text)) >= 6 ?
      concat(slice(split(":", text), 0, 5), [join(":", slice(split(":", text), 5, length(split(":", text))))]) : []
    )
  }
  texts = distinct(concat(local.pattern_texts, flatten(values(local.arn_parts))))

  # Each text as a wildcard pattern and as a literal: the anchored RE2 expression (every regular expression character but * and ? escaped
  # first), the literal prefix before the first wildcard, the literal suffix after the last one, for a pattern that ends in *, the
  # expression of the rest anchored at the start only, and its ARN components, each also a key of both maps.
  glob = {
    for text in local.texts : text => {
      text   = text
      kind   = "glob"
      wild   = can(regex("[*?]", text))
      re     = "^${replace(replace(replace(text, "/([.+^$(){}|\\[\\]\\\\])/", "\\$1"), "*", ".*"), "?", ".")}$"
      prefix = regex("^[^*?]*", text)
      suffix = regex("[^*?]*$", text)
      tail   = endswith(text, "*")
      head   = "^${replace(replace(replace(trimsuffix(text, "*"), "/([.+^$(){}|\\[\\]\\\\])/", "\\$1"), "*", ".*"), "?", ".")}"
      parts  = lookup(local.arn_parts, text, [])
    }
  }
  literal = {
    for text in local.texts : text => {
      text   = text
      kind   = "literal"
      wild   = false
      re     = "^${replace(text, "/([.+^$(){}|\\[\\]\\\\*?])/", "\\$1")}$"
      prefix = text
      suffix = text
      tail   = false
      head   = ""
      parts  = lookup(local.arn_parts, text, [])
    }
  }

  boundary_statements = {
    for arn, statements in local.boundary_documents : arn => [
      for statement in statements : {
        sid          = try(statement.Sid, "")
        effect       = statement.Effect
        not_action   = can(statement.NotAction)
        not_resource = can(statement.NotResource)
        actions      = [for pattern in flatten([try(statement.Action, statement.NotAction)]) : local.glob[lower(pattern)]]
        resources    = [for pattern in flatten([try(statement.Resource, statement.NotResource)]) : local.glob[pattern]]
        conditions = flatten([
          for operator, entries in try(statement.Condition, {}) : [
            for key, values in entries : {
              operator = operator
              key      = lower(key)
              values   = [for value in flatten([values]) : tostring(value)]
              globs    = [for value in flatten([values]) : contains(local.pattern_operators, operator) ? local.glob[tostring(value)] : local.literal[tostring(value)]]
            }
          ]
        ])
      }
    ]
  }

  # The condition keys each boundary tests in any statement.
  boundary_keys = { for arn, statements in local.boundary_statements : arn => distinct(flatten([for statement in statements : [for condition in statement.conditions : condition.key]])) }

  # Every action and resource an Allow statement of a role policy grants, as patterns, with that statement's conditions. A granted "*" of an
  # action in own_arn_services becomes the literal "*" and every ARN of the action's service.
  role_grants = flatten([
    for document in local.role_documents : [
      for statement in document.statements : [
        for action in flatten([statement.Action]) : [
          for resource in flatten([statement.Resource]) : {
            label  = "${document.role}: ${action} on ${resource}"
            role   = document.role
            action = local.glob[lower(action)]
            resources = [
              for text in(resource == "*" && contains(local.own_arn_services, lower(split(":", action)[0])) ? ["*", "arn:aws:${lower(split(":", action)[0])}:*"] : [resource]) :
              text == "*" && resource == "*" && contains(local.own_arn_services, lower(split(":", action)[0])) ? local.literal["*"] : local.glob[text]
            ]
            conditions = flatten([
              for operator, entries in try(statement.Condition, {}) : [
                for key, values in entries : {
                  operator = operator
                  key      = lower(key)
                  values   = [for value in flatten([values]) : tostring(value)]
                  globs    = [for value in flatten([values]) : contains(local.pattern_operators, operator) ? local.glob[tostring(value)] : local.literal[tostring(value)]]
                }
              ]
            ])
          }
        ]
      ] if statement.Effect == "Allow" && can(statement.Action) && can(statement.Resource)
    ]
  ])

  # Role conditions with an operator the evaluator does not model, split by whether the role's boundary tests their key.
  role_condition_operators = flatten([
    for document in local.role_documents : [
      for statement in document.statements : [
        for operator, entries in try(statement.Condition, {}) : [
          for key, values in entries : {
            label  = "${document.role} ${try(statement.Sid, "")}: condition operator ${operator} on ${lower(key)}"
            tested = contains(lookup(local.boundary_keys, lookup(var.role_boundaries, document.role, ""), []), lower(key))
            modeled = contains(local.supported_operators, operator) && (operator != "Bool" || values == "true" || values == "false") && (
              operator != "Null" || contains(["true", "false"], try(lower(tostring(one(flatten([values])))), ""))
            )
          }
        ]
      ] if statement.Effect == "Allow"
    ]
  ])

  unsupported = concat(
    flatten([
      for arn, statements in local.boundary_documents : [
        for statement in statements : [
          for key, value in try(statement.Condition.Bool, {}) : "${arn} ${try(statement.Sid, "")}: invalid Bool on ${key}"
          if !try(value == "true" || value == "false", false)
        ]
      ]
    ]),
    flatten([
      for request in local.probe_requests : [
        for key, values in request.context : "${request.label}: invalid Bool on ${key}"
        if anytrue([for statement in lookup(local.boundary_statements, request.boundary, []) : anytrue([for condition in statement.conditions : condition.operator == "Bool" && condition.key == key])]) && !contains(["true", "false"], try(one(values), ""))
      ]
    ]),
    flatten([
      for arn, statements in local.boundary_statements : [
        for statement in statements : [
          for condition in statement.conditions : "${arn} ${statement.sid}: condition operator ${condition.operator}"
          if !contains(local.supported_operators, condition.operator)
        ]
      ]
    ]),
    flatten([
      for policy in var.role_policies : [
        for statement in jsondecode(policy.policy).Statement : "${policy.role} ${try(statement.Sid, "")}: Allow with NotAction or NotResource"
        if statement.Effect == "Allow" && !(can(statement.Action) && can(statement.Resource))
      ]
    ]),
    [for condition in local.role_condition_operators : "${condition.label}, a key the boundary tests" if condition.tested && !condition.modeled],
    [for crossing in distinct(concat(local.grant_crossings, local.probe_crossings)) : "${crossing} only when a wildcard crosses an ARN component"],
  )
  narrowing_role_conditions = [for condition in local.role_condition_operators : condition.label if !condition.tested && !condition.modeled]

  role_requests = [
    for grant in local.role_grants : merge(grant, { boundary = lookup(var.role_boundaries, grant.role, "") })
  ]
  probe_requests = [
    for request in var.requests : merge(request, {
      context        = { for key, values in request.context : lower(key) => values }
      context_values = { for key, values in request.context : lower(key) => [for value in values : { text = value, parts = startswith(value, "arn:") && length(split(":", value)) >= 6 ? concat(slice(split(":", value), 0, 5), [join(":", slice(split(":", value), 5, length(split(":", value))))]) : [] }] }
      resource_parts = startswith(request.resource, "arn:") && length(split(":", request.resource)) >= 6 ? concat(slice(split(":", request.resource), 0, 5), [join(":", slice(split(":", request.resource), 5, length(split(":", request.resource))))]) : []
      boundary       = lookup(var.role_boundaries, request.role, "")
    })
  ]

  # Each role grant with the boundary statements whose action it may reach: an Allow when the granted action is inside the statement's
  # patterns (outside all of them for NotAction), a Deny when it may overlap them (may reach outside them for NotAction).
  grant_statements = [
    for request in local.role_requests : {
      label      = request.label
      known      = contains(keys(local.boundary_statements), request.boundary)
      resources  = request.resources
      conditions = request.conditions
      statements = [
        for statement in lookup(local.boundary_statements, request.boundary, []) : statement
        if statement.effect == "Allow" ? (
          statement.not_action ? !anytrue([for pattern in statement.actions : (!request.action.wild ? can(regex(pattern.re, request.action.text)) : !pattern.wild ? can(regex(request.action.re, pattern.text)) : (startswith(request.action.prefix, pattern.prefix) || startswith(pattern.prefix, request.action.prefix)) && (endswith(request.action.suffix, pattern.suffix) || endswith(pattern.suffix, request.action.suffix)))]) :
          anytrue([for pattern in statement.actions : (request.action.wild ? request.action.text == pattern.text || (pattern.tail && can(regex(pattern.head, request.action.prefix))) : can(regex(pattern.re, request.action.text)))])
          ) : (
          statement.not_action ? !anytrue([for pattern in statement.actions : (request.action.wild ? request.action.text == pattern.text || (pattern.tail && can(regex(pattern.head, request.action.prefix))) : can(regex(pattern.re, request.action.text)))]) :
          anytrue([for pattern in statement.actions : (!request.action.wild ? can(regex(pattern.re, request.action.text)) : !pattern.wild ? can(regex(request.action.re, pattern.text)) : (startswith(request.action.prefix, pattern.prefix) || startswith(pattern.prefix, request.action.prefix)) && (endswith(request.action.suffix, pattern.suffix) || endswith(pattern.suffix, request.action.suffix)))])
        )
      ]
    }
  ]

  # Each representative request with the boundary statements whose action it matches.
  probe_statements = [
    for request in local.probe_requests : merge(request, {
      known = contains(keys(local.boundary_statements), request.boundary)
      statements = [
        for statement in lookup(local.boundary_statements, request.boundary, []) : statement
        if statement.not_action != anytrue([for pattern in statement.actions : can(regex(pattern.re, lower(request.action)))])
      ]
    })
  ]

  # Every ARN comparison that holds as whole text but not by component: a resource that an Allow Resource or a Deny NotResource contains or
  # that an Allow NotResource or a Deny Resource overlaps, and a value of a boundary ArnEquals or ArnLike condition. An overlap is proven by
  # component only when both ARNs have six components, unless one side is "*" or both texts are the same.
  grant_crossings = flatten([
    for grant in local.grant_statements : [
      for statement in grant.statements : concat(
        flatten([
          for resource in grant.resources : [
            for pattern in statement.resources : "${grant.label}: ${statement.sid} ${pattern.text} reaches ${resource.text}"
            if(startswith(pattern.text, "arn:") || startswith(resource.text, "arn:")) && (
              (statement.effect == "Allow") != statement.not_resource ?
              (resource.wild ? resource.text == pattern.text || (pattern.tail && can(regex(pattern.head, resource.prefix))) : can(regex(pattern.re, resource.text))) && !
              (pattern.text == "*" || (resource.kind == pattern.kind && resource.text == pattern.text) || alltrue(concat([length(resource.parts) == 6 && length(pattern.parts) == 6], [
                for index in range(length(resource.parts) == 6 && length(pattern.parts) == 6 ? 6 : 0) : (
                  resource.kind == "glob" && local.glob[resource.parts[index]].wild ?
                  resource.parts[index] == pattern.parts[index] || (local.glob[pattern.parts[index]].tail && can(regex(local.glob[pattern.parts[index]].head, local.glob[resource.parts[index]].prefix))) :
                  can(regex(local.glob[pattern.parts[index]].re, resource.parts[index]))
                )
              ]))) :
              (!resource.wild ? can(regex(pattern.re, resource.text)) : !pattern.wild ? can(regex(resource.re, pattern.text)) :
              (startswith(resource.prefix, pattern.prefix) || startswith(pattern.prefix, resource.prefix)) && (endswith(resource.suffix, pattern.suffix) || endswith(pattern.suffix, resource.suffix))) && !
              (pattern.text == "*" || resource.text == "*" || resource.text == pattern.text || alltrue(concat([length(resource.parts) == 6 && length(pattern.parts) == 6], [
                for index in range(length(resource.parts) == 6 && length(pattern.parts) == 6 ? 6 : 0) : (
                  !(resource.kind == "glob" && local.glob[resource.parts[index]].wild) ? can(regex(local.glob[pattern.parts[index]].re, resource.parts[index])) :
                  !local.glob[pattern.parts[index]].wild ? can(regex(local.glob[resource.parts[index]].re, pattern.parts[index])) :
                  (startswith(local.glob[resource.parts[index]].prefix, local.glob[pattern.parts[index]].prefix) || startswith(local.glob[pattern.parts[index]].prefix, local.glob[resource.parts[index]].prefix)) && (endswith(local.glob[resource.parts[index]].suffix, local.glob[pattern.parts[index]].suffix) || endswith(local.glob[pattern.parts[index]].suffix, local.glob[resource.parts[index]].suffix))
                )
              ])))
            )
          ]
        ]),
        flatten([
          for condition in statement.conditions : [
            for given in grant.conditions : [
              for value in given.globs : [
                for pattern in condition.globs : "${grant.label}: ${statement.sid} ${pattern.text} reaches ${value.text}"
                if statement.effect == "Allow" && contains(["ArnEquals", "ArnLike"], condition.operator) && given.key == condition.key &&
                (value.wild ? value.text == pattern.text || (pattern.tail && can(regex(pattern.head, value.prefix))) : can(regex(pattern.re, value.text))) && !
                (pattern.text == "*" || (value.kind == pattern.kind && value.text == pattern.text) || alltrue(concat([length(value.parts) == 6 && length(pattern.parts) == 6], [
                  for index in range(length(value.parts) == 6 && length(pattern.parts) == 6 ? 6 : 0) : (
                    value.kind == "glob" && local.glob[value.parts[index]].wild ?
                    value.parts[index] == pattern.parts[index] || (local.glob[pattern.parts[index]].tail && can(regex(local.glob[pattern.parts[index]].head, local.glob[value.parts[index]].prefix))) :
                    can(regex(local.glob[pattern.parts[index]].re, value.parts[index]))
                  )
                ])))
              ]
            ]
          ]
        ]),
      )
    ]
  ])
  probe_crossings = flatten([
    for request in local.probe_statements : [
      for statement in request.statements : concat(
        [
          for pattern in statement.resources : "request ${request.label}: ${statement.sid} ${pattern.text} reaches ${request.resource}"
          if(startswith(pattern.text, "arn:") || startswith(request.resource, "arn:")) && can(regex(pattern.re, request.resource)) && !
          (pattern.text == "*" || alltrue(concat([length(request.resource_parts) == 6 && length(pattern.parts) == 6], [
            for index in range(length(request.resource_parts) == 6 && length(pattern.parts) == 6 ? 6 : 0) : can(regex(local.glob[pattern.parts[index]].re, request.resource_parts[index]))
          ])))
        ],
        flatten([
          for condition in statement.conditions : [
            for value in lookup(request.context_values, condition.key, []) : [
              for pattern in condition.globs : "request ${request.label}: ${statement.sid} ${pattern.text} reaches ${value.text}"
              if contains(["ArnEquals", "ArnLike"], condition.operator) && can(regex(pattern.re, value.text)) && !
              (pattern.text == "*" || alltrue(concat([length(value.parts) == 6 && length(pattern.parts) == 6], [
                for index in range(length(value.parts) == 6 && length(pattern.parts) == 6 ? 6 : 0) : can(regex(local.glob[pattern.parts[index]].re, value.parts[index]))
              ])))
            ]
          ]
        ]),
      )
    ]
  ])

  # A role grant is allowed by a boundary Allow statement when its action and every resource it reaches are inside the statement's patterns
  # (outside all of them for NotResource) and the grant's own conditions imply every condition of the statement. A boundary Deny statement
  # refuses it when one resource it reaches may overlap the statement's patterns (may reach outside them for NotResource), whatever the
  # conditions say, so a conditional Deny never passes unseen. A representative request is one literal request with its context, so it is
  # matched against each pattern directly.
  decisions = {
    grants = [
      for grant in local.grant_statements : {
        label = grant.label
        known = grant.known
        allows = [
          for statement in grant.statements : statement.sid
          if statement.effect == "Allow" && alltrue([
            for resource in grant.resources : statement.not_resource ? !anytrue([
              for pattern in statement.resources : (!resource.wild ? can(regex(pattern.re, resource.text)) : !pattern.wild ? can(regex(resource.re, pattern.text)) : (startswith(resource.prefix, pattern.prefix) || startswith(pattern.prefix, resource.prefix)) && (endswith(resource.suffix, pattern.suffix) || endswith(pattern.suffix, resource.suffix)))
              ]) : anytrue([
              for pattern in statement.resources : (resource.wild ? resource.text == pattern.text || (pattern.tail && can(regex(pattern.head, resource.prefix))) : can(regex(pattern.re, resource.text))) && (!(startswith(pattern.text, "arn:") || startswith(resource.text, "arn:")) ||
                (pattern.text == "*" || (resource.kind == pattern.kind && resource.text == pattern.text) || alltrue(concat([length(resource.parts) == 6 && length(pattern.parts) == 6], [
                  for index in range(length(resource.parts) == 6 && length(pattern.parts) == 6 ? 6 : 0) : (
                    resource.kind == "glob" && local.glob[resource.parts[index]].wild ?
                    resource.parts[index] == pattern.parts[index] || (local.glob[pattern.parts[index]].tail && can(regex(local.glob[pattern.parts[index]].head, local.glob[resource.parts[index]].prefix))) :
                    can(regex(local.glob[pattern.parts[index]].re, resource.parts[index]))
                  )
              ]))))
            ])
            ]) && alltrue([
            for condition in statement.conditions : (
              condition.operator == "Null" ? (
                lower(condition.values[0]) == "false" ? anytrue([
                  for given in grant.conditions : given.key == condition.key && (
                    contains(["StringEquals", "StringLike", "ArnEquals", "ArnLike"], given.operator) ||
                    (given.operator == "Null" && try(lower(given.values[0]), "") == "false")
                  )
                  ]) : anytrue([
                  for given in grant.conditions : given.key == condition.key && given.operator == "Null" && try(lower(given.values[0]), "") == "true"
                ])
              ) :
              contains(["StringEquals", "Bool"], condition.operator) ? anytrue([
                for given in grant.conditions : given.key == condition.key && given.operator == condition.operator &&
                length(given.values) > 0 && alltrue([for value in given.values : contains(condition.values, value)])
              ]) :
              contains(local.pattern_operators, condition.operator) ? anytrue([
                for given in grant.conditions : given.key == condition.key &&
                contains(condition.operator == "StringLike" ? ["StringEquals", "StringLike"] : ["StringEquals", "ArnEquals", "ArnLike"], given.operator) &&
                length(given.globs) > 0 && alltrue([
                  for value in given.globs : anytrue([
                    for pattern in condition.globs : (value.wild ? value.text == pattern.text || (pattern.tail && can(regex(pattern.head, value.prefix))) : can(regex(pattern.re, value.text))) && (condition.operator == "StringLike" ||
                      (pattern.text == "*" || (value.kind == pattern.kind && value.text == pattern.text) || alltrue(concat([length(value.parts) == 6 && length(pattern.parts) == 6], [
                        for index in range(length(value.parts) == 6 && length(pattern.parts) == 6 ? 6 : 0) : (
                          value.kind == "glob" && local.glob[value.parts[index]].wild ?
                          value.parts[index] == pattern.parts[index] || (local.glob[pattern.parts[index]].tail && can(regex(local.glob[pattern.parts[index]].head, local.glob[value.parts[index]].prefix))) :
                          can(regex(local.glob[pattern.parts[index]].re, value.parts[index]))
                        )
                    ]))))
                  ])
                ])
              ]) : false
            )
          ])
        ]
        denies = [
          for statement in grant.statements : statement.sid
          if statement.effect == "Deny" && anytrue([
            for resource in grant.resources : statement.not_resource ? !anytrue([
              for pattern in statement.resources : (resource.wild ? resource.text == pattern.text || (pattern.tail && can(regex(pattern.head, resource.prefix))) : can(regex(pattern.re, resource.text))) && (!(startswith(pattern.text, "arn:") || startswith(resource.text, "arn:")) ||
                (pattern.text == "*" || (resource.kind == pattern.kind && resource.text == pattern.text) || alltrue(concat([length(resource.parts) == 6 && length(pattern.parts) == 6], [
                  for index in range(length(resource.parts) == 6 && length(pattern.parts) == 6 ? 6 : 0) : (
                    resource.kind == "glob" && local.glob[resource.parts[index]].wild ?
                    resource.parts[index] == pattern.parts[index] || (local.glob[pattern.parts[index]].tail && can(regex(local.glob[pattern.parts[index]].head, local.glob[resource.parts[index]].prefix))) :
                    can(regex(local.glob[pattern.parts[index]].re, resource.parts[index]))
                  )
              ]))))
              ]) : anytrue([
              for pattern in statement.resources : (!resource.wild ? can(regex(pattern.re, resource.text)) : !pattern.wild ? can(regex(resource.re, pattern.text)) : (startswith(resource.prefix, pattern.prefix) || startswith(pattern.prefix, resource.prefix)) && (endswith(resource.suffix, pattern.suffix) || endswith(pattern.suffix, resource.suffix)))
            ])
          ])
        ]
      }
    ]

    probes = [
      for index, request in local.probe_statements : {
        label = request.label
        known = request.known
        allows = [
          for position, statement in request.statements : statement.sid
          if statement.effect == "Allow" && local.probe_matches[index][position].resource && local.probe_matches[index][position].conditions_hold
        ]
        denies = [
          for position, statement in request.statements : statement.sid
          if statement.effect == "Deny" && local.probe_matches[index][position].resource && local.probe_matches[index][position].conditions_deny
        ]
      }
    ]
  }

  # For each request and statement: whether the request's resource is covered (outside every pattern for NotResource), whether the
  # conditions hold for an Allow (a missing key fails a pattern operator) and for a Deny (an operator it does not model counts as holding).
  # A request matches a pattern of an ARN only when the whole text and every component match.
  probe_matches = [
    for request in local.probe_statements : [
      for statement in request.statements : {
        resource = statement.not_resource != anytrue([
          for pattern in statement.resources : can(regex(pattern.re, request.resource)) && (
            !(startswith(pattern.text, "arn:") || startswith(request.resource, "arn:")) ||
            (pattern.text == "*" || alltrue(concat([length(request.resource_parts) == 6 && length(pattern.parts) == 6], [
              for index in range(length(request.resource_parts) == 6 && length(pattern.parts) == 6 ? 6 : 0) : can(regex(local.glob[pattern.parts[index]].re, request.resource_parts[index]))
            ])))
          )
        ])
        conditions_hold = alltrue([
          for condition in statement.conditions : (
            condition.operator == "Null" ? contains(keys(request.context), condition.key) == (lower(condition.values[0]) == "false") :
            contains(["StringEquals", "Bool"], condition.operator) ? length(lookup(request.context, condition.key, [])) > 0 && alltrue([for value in lookup(request.context, condition.key, []) : contains(condition.values, value)]) :
            contains(local.pattern_operators, condition.operator) ? length(lookup(request.context_values, condition.key, [])) > 0 && alltrue([
              for value in lookup(request.context_values, condition.key, []) : anytrue([
                for pattern in condition.globs : can(regex(pattern.re, value.text)) && (
                  !contains(["ArnEquals", "ArnLike"], condition.operator) ||
                  (pattern.text == "*" || alltrue(concat([length(value.parts) == 6 && length(pattern.parts) == 6], [
                    for index in range(length(value.parts) == 6 && length(pattern.parts) == 6 ? 6 : 0) : can(regex(local.glob[pattern.parts[index]].re, value.parts[index]))
                  ])))
                )
              ])
            ]) : false
          )
        ])
        conditions_deny = alltrue([
          for condition in statement.conditions : (
            condition.operator == "Null" ? contains(keys(request.context), condition.key) == (lower(condition.values[0]) == "false") :
            contains(["StringEquals", "Bool"], condition.operator) ? length(lookup(request.context, condition.key, [])) > 0 && alltrue([for value in lookup(request.context, condition.key, []) : contains(condition.values, value)]) :
            contains(local.pattern_operators, condition.operator) ? length(lookup(request.context_values, condition.key, [])) > 0 && alltrue([
              for value in lookup(request.context_values, condition.key, []) : anytrue([
                for pattern in condition.globs : can(regex(pattern.re, value.text)) && (
                  !contains(["ArnEquals", "ArnLike"], condition.operator) ||
                  (pattern.text == "*" || alltrue(concat([length(value.parts) == 6 && length(pattern.parts) == 6], [
                    for index in range(length(value.parts) == 6 && length(pattern.parts) == 6 ? 6 : 0) : can(regex(local.glob[pattern.parts[index]].re, value.parts[index]))
                  ])))
                )
              ])
            ]) : true
          )
        ])
      }
    ]
  ]
}
