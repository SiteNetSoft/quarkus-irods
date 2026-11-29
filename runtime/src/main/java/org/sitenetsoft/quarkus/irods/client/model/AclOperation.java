package org.sitenetsoft.quarkus.irods.client.model;

/**
 * One step of an atomic ACL batch: give {@code entityName} (a user or group, "name" or
 * "name#zone") the permission on the batch's path. {@link Permission#NULL} removes the grant.
 */
public record AclOperation(String entityName, Permission permission) {

    public AclOperation {
        if (entityName == null || entityName.isBlank() || permission == null) {
            throw new IllegalArgumentException("entityName must not be blank and permission must not be null");
        }
    }
}
